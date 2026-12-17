
�w
$highway-weather-app/streamlit_app.py�v# Import python packages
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
*
���� 52810906cdf0ac1856abc4b64ba3d2d1
�w
>setup_yes/geospatial/national_highway/highway_visualization.py�v# Import python packages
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
*
���� dcb393c65bc028ac8c0d9e3f3598261a
h
	README.md/# examples
Demos of various Snowflake features
*
���� 606aecb91f0bf2b3a39276c80362c6cf
�
/setup_yes/geospatial/national_highway/README.md�# 🛣️ Highway Geospatial & Weather Analysis

This project provides a basic example for ingesting, analyzing, and visualizing geospatial and weather data related to national highways directly within Snowflake, using Streamlit in Snowflake.

---

## 📁 Repository Structure

### `data_files/` 

* Contains the **GeoJSON** files necessary for the project.
* **Data Ingestion:** These files must be downloaded and manually uploaded to a **Snowflake Internal Stage**.
* > 💡 **Production Note:** In a real-world production environment, this step would be automated, placing files directly into the Internal Stage or a Cloud Storage Bucket (e.g., S3, Azure Blob) referenced by a Snowflake **External Stage**.

---

## 📝 Key Files

| File Name | Type | Purpose |
| :--- | :--- | :--- |
| `national_highway_weather.sql` | SQL | The primary script for **end-to-end data ingestion and geospatial analysis**. Run this script to process the raw data. |
| `highway_visualization.py` | Python | The **Streamlit application script** for visualizing the processed highway and weather data in Snowsight. |

---

## 📊 Streamlit Visualization Setup

The `highway_visualization.py` script is used to power a Streamlit application directly in the Snowflake UI (Snowsight).

### Setup Steps:

1.  **Create the App:**
    * Navigate to **Projects** $\rightarrow$ **Streamlit** $\rightarrow$ **+ Streamlit App**.
    * **Configuration:** Name the application, select the appropriate database/schema, and choose a **Warehouse** (a **Medium** size is recommended). Click "**Create**."
2.  **Paste Code:** Copy the content of `highway_visualization.py` and paste it into the Snowsight Streamlit editor.
3.  **Install Dependencies:** The app requires external Python libraries. You will initially see an error (e.g., `"No module named 'pydeck'"`) until these are installed.
    * Use the **"Packages"** dropdown located above the script editor.
    * Search for and **install** the required libraries: **`pydeck`** and **`plotly`**.

The Streamlit application will now run successfully, displaying the data visualization.
*
���� 951321ed10f92fb05f7a70c592e12bf0
��
8setup_yes/ingestion/copy_snowpipe/data_files/titanic.csv��PassengerId,Survived,Pclass,Name,Sex,Age,SibSp,Parch,Ticket,Fare,Cabin,Embarked
1,0,3,"Braund, Mr. Owen Harris",male,22.0,1,0,A/5 21171,7.25,,S
2,1,1,"Cumings, Mrs. John Bradley (Florence Briggs Thayer)",female,38.0,1,0,PC 17599,71.2833,C85,C
3,1,3,"Heikkinen, Miss. Laina",female,26.0,0,0,STON/O2. 3101282,7.925,,S
4,1,1,"Futrelle, Mrs. Jacques Heath (Lily May Peel)",female,35.0,1,0,113803,53.1,C123,S
5,0,3,"Allen, Mr. William Henry",male,35.0,0,0,373450,8.05,,S
6,0,3,"Moran, Mr. James",male,,0,0,330877,8.4583,,Q
7,0,1,"McCarthy, Mr. Timothy J",male,54.0,0,0,17463,51.8625,E46,S
8,0,3,"Palsson, Master. Gosta Leonard",male,2.0,3,1,349909,21.075,,S
9,1,3,"Johnson, Mrs. Oscar W (Elisabeth Vilhelmina Berg)",female,27.0,0,2,347742,11.1333,,S
10,1,2,"Nasser, Mrs. Nicholas (Adele Achem)",female,14.0,1,0,237736,30.0708,,C
11,1,3,"Sandstrom, Miss. Marguerite Rut",female,4.0,1,1,PP 9549,16.7,G6,S
12,1,1,"Bonnell, Miss. Elizabeth",female,58.0,0,0,113783,26.55,C103,S
13,0,3,"Saundercock, Mr. William Henry",male,20.0,0,0,A/5. 2151,8.05,,S
14,0,3,"Andersson, Mr. Anders Johan",male,39.0,1,5,347082,31.275,,S
15,0,3,"Vestrom, Miss. Hulda Amanda Adolfina",female,14.0,0,0,350406,7.8542,,S
16,1,2,"Hewlett, Mrs. (Mary D Kingcome) ",female,55.0,0,0,248706,16.0,,S
17,0,3,"Rice, Master. Eugene",male,2.0,4,1,382652,29.125,,Q
18,1,2,"Williams, Mr. Charles Eugene",male,,0,0,244373,13.0,,S
19,0,3,"Vander Planke, Mrs. Julius (Emelia Maria Vandemoortele)",female,31.0,1,0,345763,18.0,,S
20,1,3,"Masselmani, Mrs. Fatima",female,,0,0,2649,7.225,,C
21,0,2,"Fynney, Mr. Joseph J",male,35.0,0,0,239865,26.0,,S
22,1,2,"Beesley, Mr. Lawrence",male,34.0,0,0,248698,13.0,D56,S
23,1,3,"McGowan, Miss. Anna ""Annie""",female,15.0,0,0,330923,8.0292,,Q
24,1,1,"Sloper, Mr. William Thompson",male,28.0,0,0,113788,35.5,A6,S
25,0,3,"Palsson, Miss. Torborg Danira",female,8.0,3,1,349909,21.075,,S
26,1,3,"Asplund, Mrs. Carl Oscar (Selma Augusta Emilia Johansson)",female,38.0,1,5,347077,31.3875,,S
27,0,3,"Emir, Mr. Farred Chehab",male,,0,0,2631,7.225,,C
28,0,1,"Fortune, Mr. Charles Alexander",male,19.0,3,2,19950,263.0,C23 C25 C27,S
29,1,3,"O'Dwyer, Miss. Ellen ""Nellie""",female,,0,0,330959,7.8792,,Q
30,0,3,"Todoroff, Mr. Lalio",male,,0,0,349216,7.8958,,S
31,0,1,"Uruchurtu, Don. Manuel E",male,40.0,0,0,PC 17601,27.7208,,C
32,1,1,"Spencer, Mrs. William Augustus (Marie Eugenie)",female,,1,0,PC 17569,146.5208,B78,C
33,1,3,"Glynn, Miss. Mary Agatha",female,,0,0,335677,7.75,,Q
34,0,2,"Wheadon, Mr. Edward H",male,66.0,0,0,C.A. 24579,10.5,,S
35,0,1,"Meyer, Mr. Edgar Joseph",male,28.0,1,0,PC 17604,82.1708,,C
36,0,1,"Holverson, Mr. Alexander Oskar",male,42.0,1,0,113789,52.0,,S
37,1,3,"Mamee, Mr. Hanna",male,,0,0,2677,7.2292,,C
38,0,3,"Cann, Mr. Ernest Charles",male,21.0,0,0,A./5. 2152,8.05,,S
39,0,3,"Vander Planke, Miss. Augusta Maria",female,18.0,2,0,345764,18.0,,S
40,1,3,"Nicola-Yarred, Miss. Jamila",female,14.0,1,0,2651,11.2417,,C
41,0,3,"Ahlin, Mrs. Johan (Johanna Persdotter Larsson)",female,40.0,1,0,7546,9.475,,S
42,0,2,"Turpin, Mrs. William John Robert (Dorothy Ann Wonnacott)",female,27.0,1,0,11668,21.0,,S
43,0,3,"Kraeff, Mr. Theodor",male,,0,0,349253,7.8958,,C
44,1,2,"Laroche, Miss. Simonne Marie Anne Andree",female,3.0,1,2,SC/Paris 2123,41.5792,,C
45,1,3,"Devaney, Miss. Margaret Delia",female,19.0,0,0,330958,7.8792,,Q
46,0,3,"Rogers, Mr. William John",male,,0,0,S.C./A.4. 23567,8.05,,S
47,0,3,"Lennon, Mr. Denis",male,,1,0,370371,15.5,,Q
48,1,3,"O'Driscoll, Miss. Bridget",female,,0,0,14311,7.75,,Q
49,0,3,"Samaan, Mr. Youssef",male,,2,0,2662,21.6792,,C
50,0,3,"Arnold-Franchi, Mrs. Josef (Josefine Franchi)",female,18.0,1,0,349237,17.8,,S
51,0,3,"Panula, Master. Juha Niilo",male,7.0,4,1,3101295,39.6875,,S
52,0,3,"Nosworthy, Mr. Richard Cater",male,21.0,0,0,A/4. 39886,7.8,,S
53,1,1,"Harper, Mrs. Henry Sleeper (Myna Haxtun)",female,49.0,1,0,PC 17572,76.7292,D33,C
54,1,2,"Faunthorpe, Mrs. Lizzie (Elizabeth Anne Wilkinson)",female,29.0,1,0,2926,26.0,,S
55,0,1,"Ostby, Mr. Engelhart Cornelius",male,65.0,0,1,113509,61.9792,B30,C
56,1,1,"Woolner, Mr. Hugh",male,,0,0,19947,35.5,C52,S
57,1,2,"Rugg, Miss. Emily",female,21.0,0,0,C.A. 31026,10.5,,S
58,0,3,"Novel, Mr. Mansouer",male,28.5,0,0,2697,7.2292,,C
59,1,2,"West, Miss. Constance Mirium",female,5.0,1,2,C.A. 34651,27.75,,S
60,0,3,"Goodwin, Master. William Frederick",male,11.0,5,2,CA 2144,46.9,,S
61,0,3,"Sirayanian, Mr. Orsen",male,22.0,0,0,2669,7.2292,,C
62,1,1,"Icard, Miss. Amelie",female,38.0,0,0,113572,80.0,B28,
63,0,1,"Harris, Mr. Henry Birkhardt",male,45.0,1,0,36973,83.475,C83,S
64,0,3,"Skoog, Master. Harald",male,4.0,3,2,347088,27.9,,S
65,0,1,"Stewart, Mr. Albert A",male,,0,0,PC 17605,27.7208,,C
66,1,3,"Moubarek, Master. Gerios",male,,1,1,2661,15.2458,,C
67,1,2,"Nye, Mrs. (Elizabeth Ramell)",female,29.0,0,0,C.A. 29395,10.5,F33,S
68,0,3,"Crease, Mr. Ernest James",male,19.0,0,0,S.P. 3464,8.1583,,S
69,1,3,"Andersson, Miss. Erna Alexandra",female,17.0,4,2,3101281,7.925,,S
70,0,3,"Kink, Mr. Vincenz",male,26.0,2,0,315151,8.6625,,S
71,0,2,"Jenkin, Mr. Stephen Curnow",male,32.0,0,0,C.A. 33111,10.5,,S
72,0,3,"Goodwin, Miss. Lillian Amy",female,16.0,5,2,CA 2144,46.9,,S
73,0,2,"Hood, Mr. Ambrose Jr",male,21.0,0,0,S.O.C. 14879,73.5,,S
74,0,3,"Chronopoulos, Mr. Apostolos",male,26.0,1,0,2680,14.4542,,C
75,1,3,"Bing, Mr. Lee",male,32.0,0,0,1601,56.4958,,S
76,0,3,"Moen, Mr. Sigurd Hansen",male,25.0,0,0,348123,7.65,F G73,S
77,0,3,"Staneff, Mr. Ivan",male,,0,0,349208,7.8958,,S
78,0,3,"Moutal, Mr. Rahamin Haim",male,,0,0,374746,8.05,,S
79,1,2,"Caldwell, Master. Alden Gates",male,0.83,0,2,248738,29.0,,S
80,1,3,"Dowdell, Miss. Elizabeth",female,30.0,0,0,364516,12.475,,S
81,0,3,"Waelens, Mr. Achille",male,22.0,0,0,345767,9.0,,S
82,1,3,"Sheerlinck, Mr. Jan Baptist",male,29.0,0,0,345779,9.5,,S
83,1,3,"McDermott, Miss. Brigdet Delia",female,,0,0,330932,7.7875,,Q
84,0,1,"Carrau, Mr. Francisco M",male,28.0,0,0,113059,47.1,,S
85,1,2,"Ilett, Miss. Bertha",female,17.0,0,0,SO/C 14885,10.5,,S
86,1,3,"Backstrom, Mrs. Karl Alfred (Maria Mathilda Gustafsson)",female,33.0,3,0,3101278,15.85,,S
87,0,3,"Ford, Mr. William Neal",male,16.0,1,3,W./C. 6608,34.375,,S
88,0,3,"Slocovski, Mr. Selman Francis",male,,0,0,SOTON/OQ 392086,8.05,,S
89,1,1,"Fortune, Miss. Mabel Helen",female,23.0,3,2,19950,263.0,C23 C25 C27,S
90,0,3,"Celotti, Mr. Francesco",male,24.0,0,0,343275,8.05,,S
91,0,3,"Christmann, Mr. Emil",male,29.0,0,0,343276,8.05,,S
92,0,3,"Andreasson, Mr. Paul Edvin",male,20.0,0,0,347466,7.8542,,S
93,0,1,"Chaffee, Mr. Herbert Fuller",male,46.0,1,0,W.E.P. 5734,61.175,E31,S
94,0,3,"Dean, Mr. Bertram Frank",male,26.0,1,2,C.A. 2315,20.575,,S
95,0,3,"Coxon, Mr. Daniel",male,59.0,0,0,364500,7.25,,S
96,0,3,"Shorney, Mr. Charles Joseph",male,,0,0,374910,8.05,,S
97,0,1,"Goldschmidt, Mr. George B",male,71.0,0,0,PC 17754,34.6542,A5,C
98,1,1,"Greenfield, Mr. William Bertram",male,23.0,0,1,PC 17759,63.3583,D10 D12,C
99,1,2,"Doling, Mrs. John T (Ada Julia Bone)",female,34.0,0,1,231919,23.0,,S
100,0,2,"Kantor, Mr. Sinai",male,34.0,1,0,244367,26.0,,S
101,0,3,"Petranec, Miss. Matilda",female,28.0,0,0,349245,7.8958,,S
102,0,3,"Petroff, Mr. Pastcho (""Pentcho"")",male,,0,0,349215,7.8958,,S
103,0,1,"White, Mr. Richard Frasar",male,21.0,0,1,35281,77.2875,D26,S
104,0,3,"Johansson, Mr. Gustaf Joel",male,33.0,0,0,7540,8.6542,,S
105,0,3,"Gustafsson, Mr. Anders Vilhelm",male,37.0,2,0,3101276,7.925,,S
106,0,3,"Mionoff, Mr. Stoytcho",male,28.0,0,0,349207,7.8958,,S
107,1,3,"Salkjelsvik, Miss. Anna Kristine",female,21.0,0,0,343120,7.65,,S
108,1,3,"Moss, Mr. Albert Johan",male,,0,0,312991,7.775,,S
109,0,3,"Rekic, Mr. Tido",male,38.0,0,0,349249,7.8958,,S
110,1,3,"Moran, Miss. Bertha",female,,1,0,371110,24.15,,Q
111,0,1,"Porter, Mr. Walter Chamberlain",male,47.0,0,0,110465,52.0,C110,S
112,0,3,"Zabour, Miss. Hileni",female,14.5,1,0,2665,14.4542,,C
113,0,3,"Barton, Mr. David John",male,22.0,0,0,324669,8.05,,S
114,0,3,"Jussila, Miss. Katriina",female,20.0,1,0,4136,9.825,,S
115,0,3,"Attalah, Miss. Malake",female,17.0,0,0,2627,14.4583,,C
116,0,3,"Pekoniemi, Mr. Edvard",male,21.0,0,0,STON/O 2. 3101294,7.925,,S
117,0,3,"Connors, Mr. Patrick",male,70.5,0,0,370369,7.75,,Q
118,0,2,"Turpin, Mr. William John Robert",male,29.0,1,0,11668,21.0,,S
119,0,1,"Baxter, Mr. Quigg Edmond",male,24.0,0,1,PC 17558,247.5208,B58 B60,C
120,0,3,"Andersson, Miss. Ellis Anna Maria",female,2.0,4,2,347082,31.275,,S
121,0,2,"Hickman, Mr. Stanley George",male,21.0,2,0,S.O.C. 14879,73.5,,S
122,0,3,"Moore, Mr. Leonard Charles",male,,0,0,A4. 54510,8.05,,S
123,0,2,"Nasser, Mr. Nicholas",male,32.5,1,0,237736,30.0708,,C
124,1,2,"Webber, Miss. Susan",female,32.5,0,0,27267,13.0,E101,S
125,0,1,"White, Mr. Percival Wayland",male,54.0,0,1,35281,77.2875,D26,S
126,1,3,"Nicola-Yarred, Master. Elias",male,12.0,1,0,2651,11.2417,,C
127,0,3,"McMahon, Mr. Martin",male,,0,0,370372,7.75,,Q
128,1,3,"Madsen, Mr. Fridtjof Arne",male,24.0,0,0,C 17369,7.1417,,S
129,1,3,"Peter, Miss. Anna",female,,1,1,2668,22.3583,F E69,C
130,0,3,"Ekstrom, Mr. Johan",male,45.0,0,0,347061,6.975,,S
131,0,3,"Drazenoic, Mr. Jozef",male,33.0,0,0,349241,7.8958,,C
132,0,3,"Coelho, Mr. Domingos Fernandeo",male,20.0,0,0,SOTON/O.Q. 3101307,7.05,,S
133,0,3,"Robins, Mrs. Alexander A (Grace Charity Laury)",female,47.0,1,0,A/5. 3337,14.5,,S
134,1,2,"Weisz, Mrs. Leopold (Mathilde Francoise Pede)",female,29.0,1,0,228414,26.0,,S
135,0,2,"Sobey, Mr. Samuel James Hayden",male,25.0,0,0,C.A. 29178,13.0,,S
136,0,2,"Richard, Mr. Emile",male,23.0,0,0,SC/PARIS 2133,15.0458,,C
137,1,1,"Newsom, Miss. Helen Monypeny",female,19.0,0,2,11752,26.2833,D47,S
138,0,1,"Futrelle, Mr. Jacques Heath",male,37.0,1,0,113803,53.1,C123,S
139,0,3,"Osen, Mr. Olaf Elon",male,16.0,0,0,7534,9.2167,,S
140,0,1,"Giglio, Mr. Victor",male,24.0,0,0,PC 17593,79.2,B86,C
141,0,3,"Boulos, Mrs. Joseph (Sultana)",female,,0,2,2678,15.2458,,C
142,1,3,"Nysten, Miss. Anna Sofia",female,22.0,0,0,347081,7.75,,S
143,1,3,"Hakkarainen, Mrs. Pekka Pietari (Elin Matilda Dolck)",female,24.0,1,0,STON/O2. 3101279,15.85,,S
144,0,3,"Burke, Mr. Jeremiah",male,19.0,0,0,365222,6.75,,Q
145,0,2,"Andrew, Mr. Edgardo Samuel",male,18.0,0,0,231945,11.5,,S
146,0,2,"Nicholls, Mr. Joseph Charles",male,19.0,1,1,C.A. 33112,36.75,,S
147,1,3,"Andersson, Mr. August Edvard (""Wennerstrom"")",male,27.0,0,0,350043,7.7958,,S
148,0,3,"Ford, Miss. Robina Maggie ""Ruby""",female,9.0,2,2,W./C. 6608,34.375,,S
149,0,2,"Navratil, Mr. Michel (""Louis M Hoffman"")",male,36.5,0,2,230080,26.0,F2,S
150,0,2,"Byles, Rev. Thomas Roussel Davids",male,42.0,0,0,244310,13.0,,S
151,0,2,"Bateman, Rev. Robert James",male,51.0,0,0,S.O.P. 1166,12.525,,S
152,1,1,"Pears, Mrs. Thomas (Edith Wearne)",female,22.0,1,0,113776,66.6,C2,S
153,0,3,"Meo, Mr. Alfonzo",male,55.5,0,0,A.5. 11206,8.05,,S
154,0,3,"van Billiard, Mr. Austin Blyler",male,40.5,0,2,A/5. 851,14.5,,S
155,0,3,"Olsen, Mr. Ole Martin",male,,0,0,Fa 265302,7.3125,,S
156,0,1,"Williams, Mr. Charles Duane",male,51.0,0,1,PC 17597,61.3792,,C
157,1,3,"Gilnagh, Miss. Katherine ""Katie""",female,16.0,0,0,35851,7.7333,,Q
158,0,3,"Corn, Mr. Harry",male,30.0,0,0,SOTON/OQ 392090,8.05,,S
159,0,3,"Smiljanic, Mr. Mile",male,,0,0,315037,8.6625,,S
160,0,3,"Sage, Master. Thomas Henry",male,,8,2,CA. 2343,69.55,,S
161,0,3,"Cribb, Mr. John Hatfield",male,44.0,0,1,371362,16.1,,S
162,1,2,"Watt, Mrs. James (Elizabeth ""Bessie"" Inglis Milne)",female,40.0,0,0,C.A. 33595,15.75,,S
163,0,3,"Bengtsson, Mr. John Viktor",male,26.0,0,0,347068,7.775,,S
164,0,3,"Calic, Mr. Jovo",male,17.0,0,0,315093,8.6625,,S
165,0,3,"Panula, Master. Eino Viljami",male,1.0,4,1,3101295,39.6875,,S
166,1,3,"Goldsmith, Master. Frank John William ""Frankie""",male,9.0,0,2,363291,20.525,,S
167,1,1,"Chibnall, Mrs. (Edith Martha Bowerman)",female,,0,1,113505,55.0,E33,S
168,0,3,"Skoog, Mrs. William (Anna Bernhardina Karlsson)",female,45.0,1,4,347088,27.9,,S
169,0,1,"Baumann, Mr. John D",male,,0,0,PC 17318,25.925,,S
170,0,3,"Ling, Mr. Lee",male,28.0,0,0,1601,56.4958,,S
171,0,1,"Van der hoef, Mr. Wyckoff",male,61.0,0,0,111240,33.5,B19,S
172,0,3,"Rice, Master. Arthur",male,4.0,4,1,382652,29.125,,Q
173,1,3,"Johnson, Miss. Eleanor Ileen",female,1.0,1,1,347742,11.1333,,S
174,0,3,"Sivola, Mr. Antti Wilhelm",male,21.0,0,0,STON/O 2. 3101280,7.925,,S
175,0,1,"Smith, Mr. James Clinch",male,56.0,0,0,17764,30.6958,A7,C
176,0,3,"Klasen, Mr. Klas Albin",male,18.0,1,1,350404,7.8542,,S
177,0,3,"Lefebre, Master. Henry Forbes",male,,3,1,4133,25.4667,,S
178,0,1,"Isham, Miss. Ann Elizabeth",female,50.0,0,0,PC 17595,28.7125,C49,C
179,0,2,"Hale, Mr. Reginald",male,30.0,0,0,250653,13.0,,S
180,0,3,"Leonard, Mr. Lionel",male,36.0,0,0,LINE,0.0,,S
181,0,3,"Sage, Miss. Constance Gladys",female,,8,2,CA. 2343,69.55,,S
182,0,2,"Pernot, Mr. Rene",male,,0,0,SC/PARIS 2131,15.05,,C
183,0,3,"Asplund, Master. Clarence Gustaf Hugo",male,9.0,4,2,347077,31.3875,,S
184,1,2,"Becker, Master. Richard F",male,1.0,2,1,230136,39.0,F4,S
185,1,3,"Kink-Heilmann, Miss. Luise Gretchen",female,4.0,0,2,315153,22.025,,S
186,0,1,"Rood, Mr. Hugh Roscoe",male,,0,0,113767,50.0,A32,S
187,1,3,"O'Brien, Mrs. Thomas (Johanna ""Hannah"" Godfrey)",female,,1,0,370365,15.5,,Q
188,1,1,"Romaine, Mr. Charles Hallace (""Mr C Rolmane"")",male,45.0,0,0,111428,26.55,,S
189,0,3,"Bourke, Mr. John",male,40.0,1,1,364849,15.5,,Q
190,0,3,"Turcin, Mr. Stjepan",male,36.0,0,0,349247,7.8958,,S
191,1,2,"Pinsky, Mrs. (Rosa)",female,32.0,0,0,234604,13.0,,S
192,0,2,"Carbines, Mr. William",male,19.0,0,0,28424,13.0,,S
193,1,3,"Andersen-Jensen, Miss. Carla Christine Nielsine",female,19.0,1,0,350046,7.8542,,S
194,1,2,"Navratil, Master. Michel M",male,3.0,1,1,230080,26.0,F2,S
195,1,1,"Brown, Mrs. James Joseph (Margaret Tobin)",female,44.0,0,0,PC 17610,27.7208,B4,C
196,1,1,"Lurette, Miss. Elise",female,58.0,0,0,PC 17569,146.5208,B80,C
197,0,3,"Mernagh, Mr. Robert",male,,0,0,368703,7.75,,Q
198,0,3,"Olsen, Mr. Karl Siegwart Andreas",male,42.0,0,1,4579,8.4042,,S
199,1,3,"Madigan, Miss. Margaret ""Maggie""",female,,0,0,370370,7.75,,Q
200,0,2,"Yrois, Miss. Henriette (""Mrs Harbeck"")",female,24.0,0,0,248747,13.0,,S
201,0,3,"Vande Walle, Mr. Nestor Cyriel",male,28.0,0,0,345770,9.5,,S
202,0,3,"Sage, Mr. Frederick",male,,8,2,CA. 2343,69.55,,S
203,0,3,"Johanson, Mr. Jakob Alfred",male,34.0,0,0,3101264,6.4958,,S
204,0,3,"Youseff, Mr. Gerious",male,45.5,0,0,2628,7.225,,C
205,1,3,"Cohen, Mr. Gurshon ""Gus""",male,18.0,0,0,A/5 3540,8.05,,S
206,0,3,"Strom, Miss. Telma Matilda",female,2.0,0,1,347054,10.4625,G6,S
207,0,3,"Backstrom, Mr. Karl Alfred",male,32.0,1,0,3101278,15.85,,S
208,1,3,"Albimona, Mr. Nassef Cassem",male,26.0,0,0,2699,18.7875,,C
209,1,3,"Carr, Miss. Helen ""Ellen""",female,16.0,0,0,367231,7.75,,Q
210,1,1,"Blank, Mr. Henry",male,40.0,0,0,112277,31.0,A31,C
211,0,3,"Ali, Mr. Ahmed",male,24.0,0,0,SOTON/O.Q. 3101311,7.05,,S
212,1,2,"Cameron, Miss. Clear Annie",female,35.0,0,0,F.C.C. 13528,21.0,,S
213,0,3,"Perkin, Mr. John Henry",male,22.0,0,0,A/5 21174,7.25,,S
214,0,2,"Givard, Mr. Hans Kristensen",male,30.0,0,0,250646,13.0,,S
215,0,3,"Kiernan, Mr. Philip",male,,1,0,367229,7.75,,Q
216,1,1,"Newell, Miss. Madeleine",female,31.0,1,0,35273,113.275,D36,C
217,1,3,"Honkanen, Miss. Eliina",female,27.0,0,0,STON/O2. 3101283,7.925,,S
218,0,2,"Jacobsohn, Mr. Sidney Samuel",male,42.0,1,0,243847,27.0,,S
219,1,1,"Bazzani, Miss. Albina",female,32.0,0,0,11813,76.2917,D15,C
220,0,2,"Harris, Mr. Walter",male,30.0,0,0,W/C 14208,10.5,,S
221,1,3,"Sunderland, Mr. Victor Francis",male,16.0,0,0,SOTON/OQ 392089,8.05,,S
222,0,2,"Bracken, Mr. James H",male,27.0,0,0,220367,13.0,,S
223,0,3,"Green, Mr. George Henry",male,51.0,0,0,21440,8.05,,S
224,0,3,"Nenkoff, Mr. Christo",male,,0,0,349234,7.8958,,S
225,1,1,"Hoyt, Mr. Frederick Maxfield",male,38.0,1,0,19943,90.0,C93,S
226,0,3,"Berglund, Mr. Karl Ivar Sven",male,22.0,0,0,PP 4348,9.35,,S
227,1,2,"Mellors, Mr. William John",male,19.0,0,0,SW/PP 751,10.5,,S
228,0,3,"Lovell, Mr. John Hall (""Henry"")",male,20.5,0,0,A/5 21173,7.25,,S
229,0,2,"Fahlstrom, Mr. Arne Jonas",male,18.0,0,0,236171,13.0,,S
230,0,3,"Lefebre, Miss. Mathilde",female,,3,1,4133,25.4667,,S
231,1,1,"Harris, Mrs. Henry Birkhardt (Irene Wallach)",female,35.0,1,0,36973,83.475,C83,S
232,0,3,"Larsson, Mr. Bengt Edvin",male,29.0,0,0,347067,7.775,,S
233,0,2,"Sjostedt, Mr. Ernst Adolf",male,59.0,0,0,237442,13.5,,S
234,1,3,"Asplund, Miss. Lillian Gertrud",female,5.0,4,2,347077,31.3875,,S
235,0,2,"Leyson, Mr. Robert William Norman",male,24.0,0,0,C.A. 29566,10.5,,S
236,0,3,"Harknett, Miss. Alice Phoebe",female,,0,0,W./C. 6609,7.55,,S
237,0,2,"Hold, Mr. Stephen",male,44.0,1,0,26707,26.0,,S
238,1,2,"Collyer, Miss. Marjorie ""Lottie""",female,8.0,0,2,C.A. 31921,26.25,,S
239,0,2,"Pengelly, Mr. Frederick William",male,19.0,0,0,28665,10.5,,S
240,0,2,"Hunt, Mr. George Henry",male,33.0,0,0,SCO/W 1585,12.275,,S
241,0,3,"Zabour, Miss. Thamine",female,,1,0,2665,14.4542,,C
242,1,3,"Murphy, Miss. Katherine ""Kate""",female,,1,0,367230,15.5,,Q
243,0,2,"Coleridge, Mr. Reginald Charles",male,29.0,0,0,W./C. 14263,10.5,,S
244,0,3,"Maenpaa, Mr. Matti Alexanteri",male,22.0,0,0,STON/O 2. 3101275,7.125,,S
245,0,3,"Attalah, Mr. Sleiman",male,30.0,0,0,2694,7.225,,C
246,0,1,"Minahan, Dr. William Edward",male,44.0,2,0,19928,90.0,C78,Q
247,0,3,"Lindahl, Miss. Agda Thorilda Viktoria",female,25.0,0,0,347071,7.775,,S
248,1,2,"Hamalainen, Mrs. William (Anna)",female,24.0,0,2,250649,14.5,,S
249,1,1,"Beckwith, Mr. Richard Leonard",male,37.0,1,1,11751,52.5542,D35,S
250,0,2,"Carter, Rev. Ernest Courtenay",male,54.0,1,0,244252,26.0,,S
251,0,3,"Reed, Mr. James George",male,,0,0,362316,7.25,,S
252,0,3,"Strom, Mrs. Wilhelm (Elna Matilda Persson)",female,29.0,1,1,347054,10.4625,G6,S
253,0,1,"Stead, Mr. William Thomas",male,62.0,0,0,113514,26.55,C87,S
254,0,3,"Lobb, Mr. William Arthur",male,30.0,1,0,A/5. 3336,16.1,,S
255,0,3,"Rosblom, Mrs. Viktor (Helena Wilhelmina)",female,41.0,0,2,370129,20.2125,,S
256,1,3,"Touma, Mrs. Darwis (Hanne Youssef Razi)",female,29.0,0,2,2650,15.2458,,C
257,1,1,"Thorne, Mrs. Gertrude Maybelle",female,,0,0,PC 17585,79.2,,C
258,1,1,"Cherry, Miss. Gladys",female,30.0,0,0,110152,86.5,B77,S
259,1,1,"Ward, Miss. Anna",female,35.0,0,0,PC 17755,512.3292,,C
260,1,2,"Parrish, Mrs. (Lutie Davis)",female,50.0,0,1,230433,26.0,,S
261,0,3,"Smith, Mr. Thomas",male,,0,0,384461,7.75,,Q
262,1,3,"Asplund, Master. Edvin Rojj Felix",male,3.0,4,2,347077,31.3875,,S
263,0,1,"Taussig, Mr. Emil",male,52.0,1,1,110413,79.65,E67,S
264,0,1,"Harrison, Mr. William",male,40.0,0,0,112059,0.0,B94,S
265,0,3,"Henry, Miss. Delia",female,,0,0,382649,7.75,,Q
266,0,2,"Reeves, Mr. David",male,36.0,0,0,C.A. 17248,10.5,,S
267,0,3,"Panula, Mr. Ernesti Arvid",male,16.0,4,1,3101295,39.6875,,S
268,1,3,"Persson, Mr. Ernst Ulrik",male,25.0,1,0,347083,7.775,,S
269,1,1,"Graham, Mrs. William Thompson (Edith Junkins)",female,58.0,0,1,PC 17582,153.4625,C125,S
270,1,1,"Bissette, Miss. Amelia",female,35.0,0,0,PC 17760,135.6333,C99,S
271,0,1,"Cairns, Mr. Alexander",male,,0,0,113798,31.0,,S
272,1,3,"Tornquist, Mr. William Henry",male,25.0,0,0,LINE,0.0,,S
273,1,2,"Mellinger, Mrs. (Elizabeth Anne Maidment)",female,41.0,0,1,250644,19.5,,S
274,0,1,"Natsch, Mr. Charles H",male,37.0,0,1,PC 17596,29.7,C118,C
275,1,3,"Healy, Miss. Hanora ""Nora""",female,,0,0,370375,7.75,,Q
276,1,1,"Andrews, Miss. Kornelia Theodosia",female,63.0,1,0,13502,77.9583,D7,S
277,0,3,"Lindblom, Miss. Augusta Charlotta",female,45.0,0,0,347073,7.75,,S
278,0,2,"Parkes, Mr. Francis ""Frank""",male,,0,0,239853,0.0,,S
279,0,3,"Rice, Master. Eric",male,7.0,4,1,382652,29.125,,Q
280,1,3,"Abbott, Mrs. Stanton (Rosa Hunt)",female,35.0,1,1,C.A. 2673,20.25,,S
281,0,3,"Duane, Mr. Frank",male,65.0,0,0,336439,7.75,,Q
282,0,3,"Olsson, Mr. Nils Johan Goransson",male,28.0,0,0,347464,7.8542,,S
283,0,3,"de Pelsmaeker, Mr. Alfons",male,16.0,0,0,345778,9.5,,S
284,1,3,"Dorking, Mr. Edward Arthur",male,19.0,0,0,A/5. 10482,8.05,,S
285,0,1,"Smith, Mr. Richard William",male,,0,0,113056,26.0,A19,S
286,0,3,"Stankovic, Mr. Ivan",male,33.0,0,0,349239,8.6625,,C
287,1,3,"de Mulder, Mr. Theodore",male,30.0,0,0,345774,9.5,,S
288,0,3,"Naidenoff, Mr. Penko",male,22.0,0,0,349206,7.8958,,S
289,1,2,"Hosono, Mr. Masabumi",male,42.0,0,0,237798,13.0,,S
290,1,3,"Connolly, Miss. Kate",female,22.0,0,0,370373,7.75,,Q
291,1,1,"Barber, Miss. Ellen ""Nellie""",female,26.0,0,0,19877,78.85,,S
292,1,1,"Bishop, Mrs. Dickinson H (Helen Walton)",female,19.0,1,0,11967,91.0792,B49,C
293,0,2,"Levy, Mr. Rene Jacques",male,36.0,0,0,SC/Paris 2163,12.875,D,C
294,0,3,"Haas, Miss. Aloisia",female,24.0,0,0,349236,8.85,,S
295,0,3,"Mineff, Mr. Ivan",male,24.0,0,0,349233,7.8958,,S
296,0,1,"Lewy, Mr. Ervin G",male,,0,0,PC 17612,27.7208,,C
297,0,3,"Hanna, Mr. Mansour",male,23.5,0,0,2693,7.2292,,C
298,0,1,"Allison, Miss. Helen Loraine",female,2.0,1,2,113781,151.55,C22 C26,S
299,1,1,"Saalfeld, Mr. Adolphe",male,,0,0,19988,30.5,C106,S
300,1,1,"Baxter, Mrs. James (Helene DeLaudeniere Chaput)",female,50.0,0,1,PC 17558,247.5208,B58 B60,C
301,1,3,"Kelly, Miss. Anna Katherine ""Annie Kate""",female,,0,0,9234,7.75,,Q
302,1,3,"McCoy, Mr. Bernard",male,,2,0,367226,23.25,,Q
303,0,3,"Johnson, Mr. William Cahoone Jr",male,19.0,0,0,LINE,0.0,,S
304,1,2,"Keane, Miss. Nora A",female,,0,0,226593,12.35,E101,Q
305,0,3,"Williams, Mr. Howard Hugh ""Harry""",male,,0,0,A/5 2466,8.05,,S
306,1,1,"Allison, Master. Hudson Trevor",male,0.92,1,2,113781,151.55,C22 C26,S
307,1,1,"Fleming, Miss. Margaret",female,,0,0,17421,110.8833,,C
308,1,1,"Penasco y Castellana, Mrs. Victor de Satode (Maria Josefa Perez de Soto y Vallejo)",female,17.0,1,0,PC 17758,108.9,C65,C
309,0,2,"Abelson, Mr. Samuel",male,30.0,1,0,P/PP 3381,24.0,,C
310,1,1,"Francatelli, Miss. Laura Mabel",female,30.0,0,0,PC 17485,56.9292,E36,C
311,1,1,"Hays, Miss. Margaret Bechstein",female,24.0,0,0,11767,83.1583,C54,C
312,1,1,"Ryerson, Miss. Emily Borie",female,18.0,2,2,PC 17608,262.375,B57 B59 B63 B66,C
313,0,2,"Lahtinen, Mrs. William (Anna Sylfven)",female,26.0,1,1,250651,26.0,,S
314,0,3,"Hendekovic, Mr. Ignjac",male,28.0,0,0,349243,7.8958,,S
315,0,2,"Hart, Mr. Benjamin",male,43.0,1,1,F.C.C. 13529,26.25,,S
316,1,3,"Nilsson, Miss. Helmina Josefina",female,26.0,0,0,347470,7.8542,,S
317,1,2,"Kantor, Mrs. Sinai (Miriam Sternin)",female,24.0,1,0,244367,26.0,,S
318,0,2,"Moraweck, Dr. Ernest",male,54.0,0,0,29011,14.0,,S
319,1,1,"Wick, Miss. Mary Natalie",female,31.0,0,2,36928,164.8667,C7,S
320,1,1,"Spedden, Mrs. Frederic Oakley (Margaretta Corning Stone)",female,40.0,1,1,16966,134.5,E34,C
321,0,3,"Dennis, Mr. Samuel",male,22.0,0,0,A/5 21172,7.25,,S
322,0,3,"Danoff, Mr. Yoto",male,27.0,0,0,349219,7.8958,,S
323,1,2,"Slayter, Miss. Hilda Mary",female,30.0,0,0,234818,12.35,,Q
324,1,2,"Caldwell, Mrs. Albert Francis (Sylvia Mae Harbaugh)",female,22.0,1,1,248738,29.0,,S
325,0,3,"Sage, Mr. George John Jr",male,,8,2,CA. 2343,69.55,,S
326,1,1,"Young, Miss. Marie Grice",female,36.0,0,0,PC 17760,135.6333,C32,C
327,0,3,"Nysveen, Mr. Johan Hansen",male,61.0,0,0,345364,6.2375,,S
328,1,2,"Ball, Mrs. (Ada E Hall)",female,36.0,0,0,28551,13.0,D,S
329,1,3,"Goldsmith, Mrs. Frank John (Emily Alice Brown)",female,31.0,1,1,363291,20.525,,S
330,1,1,"Hippach, Miss. Jean Gertrude",female,16.0,0,1,111361,57.9792,B18,C
331,1,3,"McCoy, Miss. Agnes",female,,2,0,367226,23.25,,Q
332,0,1,"Partner, Mr. Austen",male,45.5,0,0,113043,28.5,C124,S
333,0,1,"Graham, Mr. George Edward",male,38.0,0,1,PC 17582,153.4625,C91,S
334,0,3,"Vander Planke, Mr. Leo Edmondus",male,16.0,2,0,345764,18.0,,S
335,1,1,"Frauenthal, Mrs. Henry William (Clara Heinsheimer)",female,,1,0,PC 17611,133.65,,S
336,0,3,"Denkoff, Mr. Mitto",male,,0,0,349225,7.8958,,S
337,0,1,"Pears, Mr. Thomas Clinton",male,29.0,1,0,113776,66.6,C2,S
338,1,1,"Burns, Miss. Elizabeth Margaret",female,41.0,0,0,16966,134.5,E40,C
339,1,3,"Dahl, Mr. Karl Edwart",male,45.0,0,0,7598,8.05,,S
340,0,1,"Blackwell, Mr. Stephen Weart",male,45.0,0,0,113784,35.5,T,S
341,1,2,"Navratil, Master. Edmond Roger",male,2.0,1,1,230080,26.0,F2,S
342,1,1,"Fortune, Miss. Alice Elizabeth",female,24.0,3,2,19950,263.0,C23 C25 C27,S
343,0,2,"Collander, Mr. Erik Gustaf",male,28.0,0,0,248740,13.0,,S
344,0,2,"Sedgwick, Mr. Charles Frederick Waddington",male,25.0,0,0,244361,13.0,,S
345,0,2,"Fox, Mr. Stanley Hubert",male,36.0,0,0,229236,13.0,,S
346,1,2,"Brown, Miss. Amelia ""Mildred""",female,24.0,0,0,248733,13.0,F33,S
347,1,2,"Smith, Miss. Marion Elsie",female,40.0,0,0,31418,13.0,,S
348,1,3,"Davison, Mrs. Thomas Henry (Mary E Finck)",female,,1,0,386525,16.1,,S
349,1,3,"Coutts, Master. William Loch ""William""",male,3.0,1,1,C.A. 37671,15.9,,S
350,0,3,"Dimic, Mr. Jovan",male,42.0,0,0,315088,8.6625,,S
351,0,3,"Odahl, Mr. Nils Martin",male,23.0,0,0,7267,9.225,,S
352,0,1,"Williams-Lambert, Mr. Fletcher Fellows",male,,0,0,113510,35.0,C128,S
353,0,3,"Elias, Mr. Tannous",male,15.0,1,1,2695,7.2292,,C
354,0,3,"Arnold-Franchi, Mr. Josef",male,25.0,1,0,349237,17.8,,S
355,0,3,"Yousif, Mr. Wazli",male,,0,0,2647,7.225,,C
356,0,3,"Vanden Steen, Mr. Leo Peter",male,28.0,0,0,345783,9.5,,S
357,1,1,"Bowerman, Miss. Elsie Edith",female,22.0,0,1,113505,55.0,E33,S
358,0,2,"Funk, Miss. Annie Clemmer",female,38.0,0,0,237671,13.0,,S
359,1,3,"McGovern, Miss. Mary",female,,0,0,330931,7.8792,,Q
360,1,3,"Mockler, Miss. Helen Mary ""Ellie""",female,,0,0,330980,7.8792,,Q
361,0,3,"Skoog, Mr. Wilhelm",male,40.0,1,4,347088,27.9,,S
362,0,2,"del Carlo, Mr. Sebastiano",male,29.0,1,0,SC/PARIS 2167,27.7208,,C
363,0,3,"Barbara, Mrs. (Catherine David)",female,45.0,0,1,2691,14.4542,,C
364,0,3,"Asim, Mr. Adola",male,35.0,0,0,SOTON/O.Q. 3101310,7.05,,S
365,0,3,"O'Brien, Mr. Thomas",male,,1,0,370365,15.5,,Q
366,0,3,"Adahl, Mr. Mauritz Nils Martin",male,30.0,0,0,C 7076,7.25,,S
367,1,1,"Warren, Mrs. Frank Manley (Anna Sophia Atkinson)",female,60.0,1,0,110813,75.25,D37,C
368,1,3,"Moussa, Mrs. (Mantoura Boulos)",female,,0,0,2626,7.2292,,C
369,1,3,"Jermyn, Miss. Annie",female,,0,0,14313,7.75,,Q
370,1,1,"Aubart, Mme. Leontine Pauline",female,24.0,0,0,PC 17477,69.3,B35,C
371,1,1,"Harder, Mr. George Achilles",male,25.0,1,0,11765,55.4417,E50,C
372,0,3,"Wiklund, Mr. Jakob Alfred",male,18.0,1,0,3101267,6.4958,,S
373,0,3,"Beavan, Mr. William Thomas",male,19.0,0,0,323951,8.05,,S
374,0,1,"Ringhini, Mr. Sante",male,22.0,0,0,PC 17760,135.6333,,C
375,0,3,"Palsson, Miss. Stina Viola",female,3.0,3,1,349909,21.075,,S
376,1,1,"Meyer, Mrs. Edgar Joseph (Leila Saks)",female,,1,0,PC 17604,82.1708,,C
377,1,3,"Landergren, Miss. Aurora Adelia",female,22.0,0,0,C 7077,7.25,,S
378,0,1,"Widener, Mr. Harry Elkins",male,27.0,0,2,113503,211.5,C82,C
379,0,3,"Betros, Mr. Tannous",male,20.0,0,0,2648,4.0125,,C
380,0,3,"Gustafsson, Mr. Karl Gideon",male,19.0,0,0,347069,7.775,,S
381,1,1,"Bidois, Miss. Rosalie",female,42.0,0,0,PC 17757,227.525,,C
382,1,3,"Nakid, Miss. Maria (""Mary"")",female,1.0,0,2,2653,15.7417,,C
383,0,3,"Tikkanen, Mr. Juho",male,32.0,0,0,STON/O 2. 3101293,7.925,,S
384,1,1,"Holverson, Mrs. Alexander Oskar (Mary Aline Towner)",female,35.0,1,0,113789,52.0,,S
385,0,3,"Plotcharsky, Mr. Vasil",male,,0,0,349227,7.8958,,S
386,0,2,"Davies, Mr. Charles Henry",male,18.0,0,0,S.O.C. 14879,73.5,,S
387,0,3,"Goodwin, Master. Sidney Leonard",male,1.0,5,2,CA 2144,46.9,,S
388,1,2,"Buss, Miss. Kate",female,36.0,0,0,27849,13.0,,S
389,0,3,"Sadlier, Mr. Matthew",male,,0,0,367655,7.7292,,Q
390,1,2,"Lehmann, Miss. Bertha",female,17.0,0,0,SC 1748,12.0,,C
391,1,1,"Carter, Mr. William Ernest",male,36.0,1,2,113760,120.0,B96 B98,S
392,1,3,"Jansson, Mr. Carl Olof",male,21.0,0,0,350034,7.7958,,S
393,0,3,"Gustafsson, Mr. Johan Birger",male,28.0,2,0,3101277,7.925,,S
394,1,1,"Newell, Miss. Marjorie",female,23.0,1,0,35273,113.275,D36,C
395,1,3,"Sandstrom, Mrs. Hjalmar (Agnes Charlotta Bengtsson)",female,24.0,0,2,PP 9549,16.7,G6,S
396,0,3,"Johansson, Mr. Erik",male,22.0,0,0,350052,7.7958,,S
397,0,3,"Olsson, Miss. Elina",female,31.0,0,0,350407,7.8542,,S
398,0,2,"McKane, Mr. Peter David",male,46.0,0,0,28403,26.0,,S
399,0,2,"Pain, Dr. Alfred",male,23.0,0,0,244278,10.5,,S
400,1,2,"Trout, Mrs. William H (Jessie L)",female,28.0,0,0,240929,12.65,,S
401,1,3,"Niskanen, Mr. Juha",male,39.0,0,0,STON/O 2. 3101289,7.925,,S
402,0,3,"Adams, Mr. John",male,26.0,0,0,341826,8.05,,S
403,0,3,"Jussila, Miss. Mari Aina",female,21.0,1,0,4137,9.825,,S
404,0,3,"Hakkarainen, Mr. Pekka Pietari",male,28.0,1,0,STON/O2. 3101279,15.85,,S
405,0,3,"Oreskovic, Miss. Marija",female,20.0,0,0,315096,8.6625,,S
406,0,2,"Gale, Mr. Shadrach",male,34.0,1,0,28664,21.0,,S
407,0,3,"Widegren, Mr. Carl/Charles Peter",male,51.0,0,0,347064,7.75,,S
408,1,2,"Richards, Master. William Rowe",male,3.0,1,1,29106,18.75,,S
409,0,3,"Birkeland, Mr. Hans Martin Monsen",male,21.0,0,0,312992,7.775,,S
410,0,3,"Lefebre, Miss. Ida",female,,3,1,4133,25.4667,,S
411,0,3,"Sdycoff, Mr. Todor",male,,0,0,349222,7.8958,,S
412,0,3,"Hart, Mr. Henry",male,,0,0,394140,6.8583,,Q
413,1,1,"Minahan, Miss. Daisy E",female,33.0,1,0,19928,90.0,C78,Q
414,0,2,"Cunningham, Mr. Alfred Fleming",male,,0,0,239853,0.0,,S
415,1,3,"Sundman, Mr. Johan Julian",male,44.0,0,0,STON/O 2. 3101269,7.925,,S
416,0,3,"Meek, Mrs. Thomas (Annie Louise Rowley)",female,,0,0,343095,8.05,,S
417,1,2,"Drew, Mrs. James Vivian (Lulu Thorne Christian)",female,34.0,1,1,28220,32.5,,S
418,1,2,"Silven, Miss. Lyyli Karoliina",female,18.0,0,2,250652,13.0,,S
419,0,2,"Matthews, Mr. William John",male,30.0,0,0,28228,13.0,,S
420,0,3,"Van Impe, Miss. Catharina",female,10.0,0,2,345773,24.15,,S
421,0,3,"Gheorgheff, Mr. Stanio",male,,0,0,349254,7.8958,,C
422,0,3,"Charters, Mr. David",male,21.0,0,0,A/5. 13032,7.7333,,Q
423,0,3,"Zimmerman, Mr. Leo",male,29.0,0,0,315082,7.875,,S
424,0,3,"Danbom, Mrs. Ernst Gilbert (Anna Sigrid Maria Brogren)",female,28.0,1,1,347080,14.4,,S
425,0,3,"Rosblom, Mr. Viktor Richard",male,18.0,1,1,370129,20.2125,,S
426,0,3,"Wiseman, Mr. Phillippe",male,,0,0,A/4. 34244,7.25,,S
427,1,2,"Clarke, Mrs. Charles V (Ada Maria Winfield)",female,28.0,1,0,2003,26.0,,S
428,1,2,"Phillips, Miss. Kate Florence (""Mrs Kate Louise Phillips Marshall"")",female,19.0,0,0,250655,26.0,,S
429,0,3,"Flynn, Mr. James",male,,0,0,364851,7.75,,Q
430,1,3,"Pickard, Mr. Berk (Berk Trembisky)",male,32.0,0,0,SOTON/O.Q. 392078,8.05,E10,S
431,1,1,"Bjornstrom-Steffansson, Mr. Mauritz Hakan",male,28.0,0,0,110564,26.55,C52,S
432,1,3,"Thorneycroft, Mrs. Percival (Florence Kate White)",female,,1,0,376564,16.1,,S
433,1,2,"Louch, Mrs. Charles Alexander (Alice Adelaide Slow)",female,42.0,1,0,SC/AH 3085,26.0,,S
434,0,3,"Kallio, Mr. Nikolai Erland",male,17.0,0,0,STON/O 2. 3101274,7.125,,S
435,0,1,"Silvey, Mr. William Baird",male,50.0,1,0,13507,55.9,E44,S
436,1,1,"Carter, Miss. Lucile Polk",female,14.0,1,2,113760,120.0,B96 B98,S
437,0,3,"Ford, Miss. Doolina Margaret ""Daisy""",female,21.0,2,2,W./C. 6608,34.375,,S
438,1,2,"Richards, Mrs. Sidney (Emily Hocking)",female,24.0,2,3,29106,18.75,,S
439,0,1,"Fortune, Mr. Mark",male,64.0,1,4,19950,263.0,C23 C25 C27,S
440,0,2,"Kvillner, Mr. Johan Henrik Johannesson",male,31.0,0,0,C.A. 18723,10.5,,S
441,1,2,"Hart, Mrs. Benjamin (Esther Ada Bloomfield)",female,45.0,1,1,F.C.C. 13529,26.25,,S
442,0,3,"Hampe, Mr. Leon",male,20.0,0,0,345769,9.5,,S
443,0,3,"Petterson, Mr. Johan Emil",male,25.0,1,0,347076,7.775,,S
444,1,2,"Reynaldo, Ms. Encarnacion",female,28.0,0,0,230434,13.0,,S
445,1,3,"Johannesen-Bratthammer, Mr. Bernt",male,,0,0,65306,8.1125,,S
446,1,1,"Dodge, Master. Washington",male,4.0,0,2,33638,81.8583,A34,S
447,1,2,"Mellinger, Miss. Madeleine Violet",female,13.0,0,1,250644,19.5,,S
448,1,1,"Seward, Mr. Frederic Kimber",male,34.0,0,0,113794,26.55,,S
449,1,3,"Baclini, Miss. Marie Catherine",female,5.0,2,1,2666,19.2583,,C
450,1,1,"Peuchen, Major. Arthur Godfrey",male,52.0,0,0,113786,30.5,C104,S
451,0,2,"West, Mr. Edwy Arthur",male,36.0,1,2,C.A. 34651,27.75,,S
452,0,3,"Hagland, Mr. Ingvald Olai Olsen",male,,1,0,65303,19.9667,,S
453,0,1,"Foreman, Mr. Benjamin Laventall",male,30.0,0,0,113051,27.75,C111,C
454,1,1,"Goldenberg, Mr. Samuel L",male,49.0,1,0,17453,89.1042,C92,C
455,0,3,"Peduzzi, Mr. Joseph",male,,0,0,A/5 2817,8.05,,S
456,1,3,"Jalsevac, Mr. Ivan",male,29.0,0,0,349240,7.8958,,C
457,0,1,"Millet, Mr. Francis Davis",male,65.0,0,0,13509,26.55,E38,S
458,1,1,"Kenyon, Mrs. Frederick R (Marion)",female,,1,0,17464,51.8625,D21,S
459,1,2,"Toomey, Miss. Ellen",female,50.0,0,0,F.C.C. 13531,10.5,,S
460,0,3,"O'Connor, Mr. Maurice",male,,0,0,371060,7.75,,Q
461,1,1,"Anderson, Mr. Harry",male,48.0,0,0,19952,26.55,E12,S
462,0,3,"Morley, Mr. William",male,34.0,0,0,364506,8.05,,S
463,0,1,"Gee, Mr. Arthur H",male,47.0,0,0,111320,38.5,E63,S
464,0,2,"Milling, Mr. Jacob Christian",male,48.0,0,0,234360,13.0,,S
465,0,3,"Maisner, Mr. Simon",male,,0,0,A/S 2816,8.05,,S
466,0,3,"Goncalves, Mr. Manuel Estanslas",male,38.0,0,0,SOTON/O.Q. 3101306,7.05,,S
467,0,2,"Campbell, Mr. William",male,,0,0,239853,0.0,,S
468,0,1,"Smart, Mr. John Montgomery",male,56.0,0,0,113792,26.55,,S
469,0,3,"Scanlan, Mr. James",male,,0,0,36209,7.725,,Q
470,1,3,"Baclini, Miss. Helene Barbara",female,0.75,2,1,2666,19.2583,,C
471,0,3,"Keefe, Mr. Arthur",male,,0,0,323592,7.25,,S
472,0,3,"Cacic, Mr. Luka",male,38.0,0,0,315089,8.6625,,S
473,1,2,"West, Mrs. Edwy Arthur (Ada Mary Worth)",female,33.0,1,2,C.A. 34651,27.75,,S
474,1,2,"Jerwan, Mrs. Amin S (Marie Marthe Thuillard)",female,23.0,0,0,SC/AH Basle 541,13.7917,D,C
475,0,3,"Strandberg, Miss. Ida Sofia",female,22.0,0,0,7553,9.8375,,S
476,0,1,"Clifford, Mr. George Quincy",male,,0,0,110465,52.0,A14,S
477,0,2,"Renouf, Mr. Peter Henry",male,34.0,1,0,31027,21.0,,S
478,0,3,"Braund, Mr. Lewis Richard",male,29.0,1,0,3460,7.0458,,S
479,0,3,"Karlsson, Mr. Nils August",male,22.0,0,0,350060,7.5208,,S
480,1,3,"Hirvonen, Miss. Hildur E",female,2.0,0,1,3101298,12.2875,,S
481,0,3,"Goodwin, Master. Harold Victor",male,9.0,5,2,CA 2144,46.9,,S
482,0,2,"Frost, Mr. Anthony Wood ""Archie""",male,,0,0,239854,0.0,,S
483,0,3,"Rouse, Mr. Richard Henry",male,50.0,0,0,A/5 3594,8.05,,S
484,1,3,"Turkula, Mrs. (Hedwig)",female,63.0,0,0,4134,9.5875,,S
485,1,1,"Bishop, Mr. Dickinson H",male,25.0,1,0,11967,91.0792,B49,C
486,0,3,"Lefebre, Miss. Jeannie",female,,3,1,4133,25.4667,,S
487,1,1,"Hoyt, Mrs. Frederick Maxfield (Jane Anne Forby)",female,35.0,1,0,19943,90.0,C93,S
488,0,1,"Kent, Mr. Edward Austin",male,58.0,0,0,11771,29.7,B37,C
489,0,3,"Somerton, Mr. Francis William",male,30.0,0,0,A.5. 18509,8.05,,S
490,1,3,"Coutts, Master. Eden Leslie ""Neville""",male,9.0,1,1,C.A. 37671,15.9,,S
491,0,3,"Hagland, Mr. Konrad Mathias Reiersen",male,,1,0,65304,19.9667,,S
492,0,3,"Windelov, Mr. Einar",male,21.0,0,0,SOTON/OQ 3101317,7.25,,S
493,0,1,"Molson, Mr. Harry Markland",male,55.0,0,0,113787,30.5,C30,S
494,0,1,"Artagaveytia, Mr. Ramon",male,71.0,0,0,PC 17609,49.5042,,C
495,0,3,"Stanley, Mr. Edward Roland",male,21.0,0,0,A/4 45380,8.05,,S
496,0,3,"Yousseff, Mr. Gerious",male,,0,0,2627,14.4583,,C
497,1,1,"Eustis, Miss. Elizabeth Mussey",female,54.0,1,0,36947,78.2667,D20,C
498,0,3,"Shellard, Mr. Frederick William",male,,0,0,C.A. 6212,15.1,,S
499,0,1,"Allison, Mrs. Hudson J C (Bessie Waldo Daniels)",female,25.0,1,2,113781,151.55,C22 C26,S
500,0,3,"Svensson, Mr. Olof",male,24.0,0,0,350035,7.7958,,S
501,0,3,"Calic, Mr. Petar",male,17.0,0,0,315086,8.6625,,S
502,0,3,"Canavan, Miss. Mary",female,21.0,0,0,364846,7.75,,Q
503,0,3,"O'Sullivan, Miss. Bridget Mary",female,,0,0,330909,7.6292,,Q
504,0,3,"Laitinen, Miss. Kristina Sofia",female,37.0,0,0,4135,9.5875,,S
505,1,1,"Maioni, Miss. Roberta",female,16.0,0,0,110152,86.5,B79,S
506,0,1,"Penasco y Castellana, Mr. Victor de Satode",male,18.0,1,0,PC 17758,108.9,C65,C
507,1,2,"Quick, Mrs. Frederick Charles (Jane Richards)",female,33.0,0,2,26360,26.0,,S
508,1,1,"Bradley, Mr. George (""George Arthur Brayton"")",male,,0,0,111427,26.55,,S
509,0,3,"Olsen, Mr. Henry Margido",male,28.0,0,0,C 4001,22.525,,S
510,1,3,"Lang, Mr. Fang",male,26.0,0,0,1601,56.4958,,S
511,1,3,"Daly, Mr. Eugene Patrick",male,29.0,0,0,382651,7.75,,Q
512,0,3,"Webber, Mr. James",male,,0,0,SOTON/OQ 3101316,8.05,,S
513,1,1,"McGough, Mr. James Robert",male,36.0,0,0,PC 17473,26.2875,E25,S
514,1,1,"Rothschild, Mrs. Martin (Elizabeth L. Barrett)",female,54.0,1,0,PC 17603,59.4,,C
515,0,3,"Coleff, Mr. Satio",male,24.0,0,0,349209,7.4958,,S
516,0,1,"Walker, Mr. William Anderson",male,47.0,0,0,36967,34.0208,D46,S
517,1,2,"Lemore, Mrs. (Amelia Milley)",female,34.0,0,0,C.A. 34260,10.5,F33,S
518,0,3,"Ryan, Mr. Patrick",male,,0,0,371110,24.15,,Q
519,1,2,"Angle, Mrs. William A (Florence ""Mary"" Agnes Hughes)",female,36.0,1,0,226875,26.0,,S
520,0,3,"Pavlovic, Mr. Stefo",male,32.0,0,0,349242,7.8958,,S
521,1,1,"Perreault, Miss. Anne",female,30.0,0,0,12749,93.5,B73,S
522,0,3,"Vovk, Mr. Janko",male,22.0,0,0,349252,7.8958,,S
523,0,3,"Lahoud, Mr. Sarkis",male,,0,0,2624,7.225,,C
524,1,1,"Hippach, Mrs. Louis Albert (Ida Sophia Fischer)",female,44.0,0,1,111361,57.9792,B18,C
525,0,3,"Kassem, Mr. Fared",male,,0,0,2700,7.2292,,C
526,0,3,"Farrell, Mr. James",male,40.5,0,0,367232,7.75,,Q
527,1,2,"Ridsdale, Miss. Lucy",female,50.0,0,0,W./C. 14258,10.5,,S
528,0,1,"Farthing, Mr. John",male,,0,0,PC 17483,221.7792,C95,S
529,0,3,"Salonen, Mr. Johan Werner",male,39.0,0,0,3101296,7.925,,S
530,0,2,"Hocking, Mr. Richard George",male,23.0,2,1,29104,11.5,,S
531,1,2,"Quick, Miss. Phyllis May",female,2.0,1,1,26360,26.0,,S
532,0,3,"Toufik, Mr. Nakli",male,,0,0,2641,7.2292,,C
533,0,3,"Elias, Mr. Joseph Jr",male,17.0,1,1,2690,7.2292,,C
534,1,3,"Peter, Mrs. Catherine (Catherine Rizk)",female,,0,2,2668,22.3583,,C
535,0,3,"Cacic, Miss. Marija",female,30.0,0,0,315084,8.6625,,S
536,1,2,"Hart, Miss. Eva Miriam",female,7.0,0,2,F.C.C. 13529,26.25,,S
537,0,1,"Butt, Major. Archibald Willingham",male,45.0,0,0,113050,26.55,B38,S
538,1,1,"LeRoy, Miss. Bertha",female,30.0,0,0,PC 17761,106.425,,C
539,0,3,"Risien, Mr. Samuel Beard",male,,0,0,364498,14.5,,S
540,1,1,"Frolicher, Miss. Hedwig Margaritha",female,22.0,0,2,13568,49.5,B39,C
541,1,1,"Crosby, Miss. Harriet R",female,36.0,0,2,WE/P 5735,71.0,B22,S
542,0,3,"Andersson, Miss. Ingeborg Constanzia",female,9.0,4,2,347082,31.275,,S
543,0,3,"Andersson, Miss. Sigrid Elisabeth",female,11.0,4,2,347082,31.275,,S
544,1,2,"Beane, Mr. Edward",male,32.0,1,0,2908,26.0,,S
545,0,1,"Douglas, Mr. Walter Donald",male,50.0,1,0,PC 17761,106.425,C86,C
546,0,1,"Nicholson, Mr. Arthur Ernest",male,64.0,0,0,693,26.0,,S
547,1,2,"Beane, Mrs. Edward (Ethel Clarke)",female,19.0,1,0,2908,26.0,,S
548,1,2,"Padro y Manent, Mr. Julian",male,,0,0,SC/PARIS 2146,13.8625,,C
549,0,3,"Goldsmith, Mr. Frank John",male,33.0,1,1,363291,20.525,,S
550,1,2,"Davies, Master. John Morgan Jr",male,8.0,1,1,C.A. 33112,36.75,,S
551,1,1,"Thayer, Mr. John Borland Jr",male,17.0,0,2,17421,110.8833,C70,C
552,0,2,"Sharp, Mr. Percival James R",male,27.0,0,0,244358,26.0,,S
553,0,3,"O'Brien, Mr. Timothy",male,,0,0,330979,7.8292,,Q
554,1,3,"Leeni, Mr. Fahim (""Philip Zenni"")",male,22.0,0,0,2620,7.225,,C
555,1,3,"Ohman, Miss. Velin",female,22.0,0,0,347085,7.775,,S
556,0,1,"Wright, Mr. George",male,62.0,0,0,113807,26.55,,S
557,1,1,"Duff Gordon, Lady. (Lucille Christiana Sutherland) (""Mrs Morgan"")",female,48.0,1,0,11755,39.6,A16,C
558,0,1,"Robbins, Mr. Victor",male,,0,0,PC 17757,227.525,,C
559,1,1,"Taussig, Mrs. Emil (Tillie Mandelbaum)",female,39.0,1,1,110413,79.65,E67,S
560,1,3,"de Messemaeker, Mrs. Guillaume Joseph (Emma)",female,36.0,1,0,345572,17.4,,S
561,0,3,"Morrow, Mr. Thomas Rowan",male,,0,0,372622,7.75,,Q
562,0,3,"Sivic, Mr. Husein",male,40.0,0,0,349251,7.8958,,S
563,0,2,"Norman, Mr. Robert Douglas",male,28.0,0,0,218629,13.5,,S
564,0,3,"Simmons, Mr. John",male,,0,0,SOTON/OQ 392082,8.05,,S
565,0,3,"Meanwell, Miss. (Marion Ogden)",female,,0,0,SOTON/O.Q. 392087,8.05,,S
566,0,3,"Davies, Mr. Alfred J",male,24.0,2,0,A/4 48871,24.15,,S
567,0,3,"Stoytcheff, Mr. Ilia",male,19.0,0,0,349205,7.8958,,S
568,0,3,"Palsson, Mrs. Nils (Alma Cornelia Berglund)",female,29.0,0,4,349909,21.075,,S
569,0,3,"Doharr, Mr. Tannous",male,,0,0,2686,7.2292,,C
570,1,3,"Jonsson, Mr. Carl",male,32.0,0,0,350417,7.8542,,S
571,1,2,"Harris, Mr. George",male,62.0,0,0,S.W./PP 752,10.5,,S
572,1,1,"Appleton, Mrs. Edward Dale (Charlotte Lamson)",female,53.0,2,0,11769,51.4792,C101,S
573,1,1,"Flynn, Mr. John Irwin (""Irving"")",male,36.0,0,0,PC 17474,26.3875,E25,S
574,1,3,"Kelly, Miss. Mary",female,,0,0,14312,7.75,,Q
575,0,3,"Rush, Mr. Alfred George John",male,16.0,0,0,A/4. 20589,8.05,,S
576,0,3,"Patchett, Mr. George",male,19.0,0,0,358585,14.5,,S
577,1,2,"Garside, Miss. Ethel",female,34.0,0,0,243880,13.0,,S
578,1,1,"Silvey, Mrs. William Baird (Alice Munger)",female,39.0,1,0,13507,55.9,E44,S
579,0,3,"Caram, Mrs. Joseph (Maria Elias)",female,,1,0,2689,14.4583,,C
580,1,3,"Jussila, Mr. Eiriik",male,32.0,0,0,STON/O 2. 3101286,7.925,,S
581,1,2,"Christy, Miss. Julie Rachel",female,25.0,1,1,237789,30.0,,S
582,1,1,"Thayer, Mrs. John Borland (Marian Longstreth Morris)",female,39.0,1,1,17421,110.8833,C68,C
583,0,2,"Downton, Mr. William James",male,54.0,0,0,28403,26.0,,S
584,0,1,"Ross, Mr. John Hugo",male,36.0,0,0,13049,40.125,A10,C
585,0,3,"Paulner, Mr. Uscher",male,,0,0,3411,8.7125,,C
586,1,1,"Taussig, Miss. Ruth",female,18.0,0,2,110413,79.65,E68,S
587,0,2,"Jarvis, Mr. John Denzil",male,47.0,0,0,237565,15.0,,S
588,1,1,"Frolicher-Stehli, Mr. Maxmillian",male,60.0,1,1,13567,79.2,B41,C
589,0,3,"Gilinski, Mr. Eliezer",male,22.0,0,0,14973,8.05,,S
590,0,3,"Murdlin, Mr. Joseph",male,,0,0,A./5. 3235,8.05,,S
591,0,3,"Rintamaki, Mr. Matti",male,35.0,0,0,STON/O 2. 3101273,7.125,,S
592,1,1,"Stephenson, Mrs. Walter Bertram (Martha Eustis)",female,52.0,1,0,36947,78.2667,D20,C
593,0,3,"Elsbury, Mr. William James",male,47.0,0,0,A/5 3902,7.25,,S
594,0,3,"Bourke, Miss. Mary",female,,0,2,364848,7.75,,Q
595,0,2,"Chapman, Mr. John Henry",male,37.0,1,0,SC/AH 29037,26.0,,S
596,0,3,"Van Impe, Mr. Jean Baptiste",male,36.0,1,1,345773,24.15,,S
597,1,2,"Leitch, Miss. Jessie Wills",female,,0,0,248727,33.0,,S
598,0,3,"Johnson, Mr. Alfred",male,49.0,0,0,LINE,0.0,,S
599,0,3,"Boulos, Mr. Hanna",male,,0,0,2664,7.225,,C
600,1,1,"Duff Gordon, Sir. Cosmo Edmund (""Mr Morgan"")",male,49.0,1,0,PC 17485,56.9292,A20,C
601,1,2,"Jacobsohn, Mrs. Sidney Samuel (Amy Frances Christy)",female,24.0,2,1,243847,27.0,,S
602,0,3,"Slabenoff, Mr. Petco",male,,0,0,349214,7.8958,,S
603,0,1,"Harrington, Mr. Charles H",male,,0,0,113796,42.4,,S
604,0,3,"Torber, Mr. Ernst William",male,44.0,0,0,364511,8.05,,S
605,1,1,"Homer, Mr. Harry (""Mr E Haven"")",male,35.0,0,0,111426,26.55,,C
606,0,3,"Lindell, Mr. Edvard Bengtsson",male,36.0,1,0,349910,15.55,,S
607,0,3,"Karaic, Mr. Milan",male,30.0,0,0,349246,7.8958,,S
608,1,1,"Daniel, Mr. Robert Williams",male,27.0,0,0,113804,30.5,,S
609,1,2,"Laroche, Mrs. Joseph (Juliette Marie Louise Lafargue)",female,22.0,1,2,SC/Paris 2123,41.5792,,C
610,1,1,"Shutes, Miss. Elizabeth W",female,40.0,0,0,PC 17582,153.4625,C125,S
611,0,3,"Andersson, Mrs. Anders Johan (Alfrida Konstantia Brogren)",female,39.0,1,5,347082,31.275,,S
612,0,3,"Jardin, Mr. Jose Neto",male,,0,0,SOTON/O.Q. 3101305,7.05,,S
613,1,3,"Murphy, Miss. Margaret Jane",female,,1,0,367230,15.5,,Q
614,0,3,"Horgan, Mr. John",male,,0,0,370377,7.75,,Q
615,0,3,"Brocklebank, Mr. William Alfred",male,35.0,0,0,364512,8.05,,S
616,1,2,"Herman, Miss. Alice",female,24.0,1,2,220845,65.0,,S
617,0,3,"Danbom, Mr. Ernst Gilbert",male,34.0,1,1,347080,14.4,,S
618,0,3,"Lobb, Mrs. William Arthur (Cordelia K Stanlick)",female,26.0,1,0,A/5. 3336,16.1,,S
619,1,2,"Becker, Miss. Marion Louise",female,4.0,2,1,230136,39.0,F4,S
620,0,2,"Gavey, Mr. Lawrence",male,26.0,0,0,31028,10.5,,S
621,0,3,"Yasbeck, Mr. Antoni",male,27.0,1,0,2659,14.4542,,C
622,1,1,"Kimball, Mr. Edwin Nelson Jr",male,42.0,1,0,11753,52.5542,D19,S
623,1,3,"Nakid, Mr. Sahid",male,20.0,1,1,2653,15.7417,,C
624,0,3,"Hansen, Mr. Henry Damsgaard",male,21.0,0,0,350029,7.8542,,S
625,0,3,"Bowen, Mr. David John ""Dai""",male,21.0,0,0,54636,16.1,,S
626,0,1,"Sutton, Mr. Frederick",male,61.0,0,0,36963,32.3208,D50,S
627,0,2,"Kirkland, Rev. Charles Leonard",male,57.0,0,0,219533,12.35,,Q
628,1,1,"Longley, Miss. Gretchen Fiske",female,21.0,0,0,13502,77.9583,D9,S
629,0,3,"Bostandyeff, Mr. Guentcho",male,26.0,0,0,349224,7.8958,,S
630,0,3,"O'Connell, Mr. Patrick D",male,,0,0,334912,7.7333,,Q
631,1,1,"Barkworth, Mr. Algernon Henry Wilson",male,80.0,0,0,27042,30.0,A23,S
632,0,3,"Lundahl, Mr. Johan Svensson",male,51.0,0,0,347743,7.0542,,S
633,1,1,"Stahelin-Maeglin, Dr. Max",male,32.0,0,0,13214,30.5,B50,C
634,0,1,"Parr, Mr. William Henry Marsh",male,,0,0,112052,0.0,,S
635,0,3,"Skoog, Miss. Mabel",female,9.0,3,2,347088,27.9,,S
636,1,2,"Davis, Miss. Mary",female,28.0,0,0,237668,13.0,,S
637,0,3,"Leinonen, Mr. Antti Gustaf",male,32.0,0,0,STON/O 2. 3101292,7.925,,S
638,0,2,"Collyer, Mr. Harvey",male,31.0,1,1,C.A. 31921,26.25,,S
639,0,3,"Panula, Mrs. Juha (Maria Emilia Ojala)",female,41.0,0,5,3101295,39.6875,,S
640,0,3,"Thorneycroft, Mr. Percival",male,,1,0,376564,16.1,,S
641,0,3,"Jensen, Mr. Hans Peder",male,20.0,0,0,350050,7.8542,,S
642,1,1,"Sagesser, Mlle. Emma",female,24.0,0,0,PC 17477,69.3,B35,C
643,0,3,"Skoog, Miss. Margit Elizabeth",female,2.0,3,2,347088,27.9,,S
644,1,3,"Foo, Mr. Choong",male,,0,0,1601,56.4958,,S
645,1,3,"Baclini, Miss. Eugenie",female,0.75,2,1,2666,19.2583,,C
646,1,1,"Harper, Mr. Henry Sleeper",male,48.0,1,0,PC 17572,76.7292,D33,C
647,0,3,"Cor, Mr. Liudevit",male,19.0,0,0,349231,7.8958,,S
648,1,1,"Simonius-Blumer, Col. Oberst Alfons",male,56.0,0,0,13213,35.5,A26,C
649,0,3,"Willey, Mr. Edward",male,,0,0,S.O./P.P. 751,7.55,,S
650,1,3,"Stanley, Miss. Amy Zillah Elsie",female,23.0,0,0,CA. 2314,7.55,,S
651,0,3,"Mitkoff, Mr. Mito",male,,0,0,349221,7.8958,,S
652,1,2,"Doling, Miss. Elsie",female,18.0,0,1,231919,23.0,,S
653,0,3,"Kalvik, Mr. Johannes Halvorsen",male,21.0,0,0,8475,8.4333,,S
654,1,3,"O'Leary, Miss. Hanora ""Norah""",female,,0,0,330919,7.8292,,Q
655,0,3,"Hegarty, Miss. Hanora ""Nora""",female,18.0,0,0,365226,6.75,,Q
656,0,2,"Hickman, Mr. Leonard Mark",male,24.0,2,0,S.O.C. 14879,73.5,,S
657,0,3,"Radeff, Mr. Alexander",male,,0,0,349223,7.8958,,S
658,0,3,"Bourke, Mrs. John (Catherine)",female,32.0,1,1,364849,15.5,,Q
659,0,2,"Eitemiller, Mr. George Floyd",male,23.0,0,0,29751,13.0,,S
660,0,1,"Newell, Mr. Arthur Webster",male,58.0,0,2,35273,113.275,D48,C
661,1,1,"Frauenthal, Dr. Henry William",male,50.0,2,0,PC 17611,133.65,,S
662,0,3,"Badt, Mr. Mohamed",male,40.0,0,0,2623,7.225,,C
663,0,1,"Colley, Mr. Edward Pomeroy",male,47.0,0,0,5727,25.5875,E58,S
664,0,3,"Coleff, Mr. Peju",male,36.0,0,0,349210,7.4958,,S
665,1,3,"Lindqvist, Mr. Eino William",male,20.0,1,0,STON/O 2. 3101285,7.925,,S
666,0,2,"Hickman, Mr. Lewis",male,32.0,2,0,S.O.C. 14879,73.5,,S
667,0,2,"Butler, Mr. Reginald Fenton",male,25.0,0,0,234686,13.0,,S
668,0,3,"Rommetvedt, Mr. Knud Paust",male,,0,0,312993,7.775,,S
669,0,3,"Cook, Mr. Jacob",male,43.0,0,0,A/5 3536,8.05,,S
670,1,1,"Taylor, Mrs. Elmer Zebley (Juliet Cummins Wright)",female,,1,0,19996,52.0,C126,S
671,1,2,"Brown, Mrs. Thomas William Solomon (Elizabeth Catherine Ford)",female,40.0,1,1,29750,39.0,,S
672,0,1,"Davidson, Mr. Thornton",male,31.0,1,0,F.C. 12750,52.0,B71,S
673,0,2,"Mitchell, Mr. Henry Michael",male,70.0,0,0,C.A. 24580,10.5,,S
674,1,2,"Wilhelms, Mr. Charles",male,31.0,0,0,244270,13.0,,S
675,0,2,"Watson, Mr. Ennis Hastings",male,,0,0,239856,0.0,,S
676,0,3,"Edvardsson, Mr. Gustaf Hjalmar",male,18.0,0,0,349912,7.775,,S
677,0,3,"Sawyer, Mr. Frederick Charles",male,24.5,0,0,342826,8.05,,S
678,1,3,"Turja, Miss. Anna Sofia",female,18.0,0,0,4138,9.8417,,S
679,0,3,"Goodwin, Mrs. Frederick (Augusta Tyler)",female,43.0,1,6,CA 2144,46.9,,S
680,1,1,"Cardeza, Mr. Thomas Drake Martinez",male,36.0,0,1,PC 17755,512.3292,B51 B53 B55,C
681,0,3,"Peters, Miss. Katie",female,,0,0,330935,8.1375,,Q
682,1,1,"Hassab, Mr. Hammad",male,27.0,0,0,PC 17572,76.7292,D49,C
683,0,3,"Olsvigen, Mr. Thor Anderson",male,20.0,0,0,6563,9.225,,S
684,0,3,"Goodwin, Mr. Charles Edward",male,14.0,5,2,CA 2144,46.9,,S
685,0,2,"Brown, Mr. Thomas William Solomon",male,60.0,1,1,29750,39.0,,S
686,0,2,"Laroche, Mr. Joseph Philippe Lemercier",male,25.0,1,2,SC/Paris 2123,41.5792,,C
687,0,3,"Panula, Mr. Jaako Arnold",male,14.0,4,1,3101295,39.6875,,S
688,0,3,"Dakic, Mr. Branko",male,19.0,0,0,349228,10.1708,,S
689,0,3,"Fischer, Mr. Eberhard Thelander",male,18.0,0,0,350036,7.7958,,S
690,1,1,"Madill, Miss. Georgette Alexandra",female,15.0,0,1,24160,211.3375,B5,S
691,1,1,"Dick, Mr. Albert Adrian",male,31.0,1,0,17474,57.0,B20,S
692,1,3,"Karun, Miss. Manca",female,4.0,0,1,349256,13.4167,,C
693,1,3,"Lam, Mr. Ali",male,,0,0,1601,56.4958,,S
694,0,3,"Saad, Mr. Khalil",male,25.0,0,0,2672,7.225,,C
695,0,1,"Weir, Col. John",male,60.0,0,0,113800,26.55,,S
696,0,2,"Chapman, Mr. Charles Henry",male,52.0,0,0,248731,13.5,,S
697,0,3,"Kelly, Mr. James",male,44.0,0,0,363592,8.05,,S
698,1,3,"Mullens, Miss. Katherine ""Katie""",female,,0,0,35852,7.7333,,Q
699,0,1,"Thayer, Mr. John Borland",male,49.0,1,1,17421,110.8833,C68,C
700,0,3,"Humblen, Mr. Adolf Mathias Nicolai Olsen",male,42.0,0,0,348121,7.65,F G63,S
701,1,1,"Astor, Mrs. John Jacob (Madeleine Talmadge Force)",female,18.0,1,0,PC 17757,227.525,C62 C64,C
702,1,1,"Silverthorne, Mr. Spencer Victor",male,35.0,0,0,PC 17475,26.2875,E24,S
703,0,3,"Barbara, Miss. Saiide",female,18.0,0,1,2691,14.4542,,C
704,0,3,"Gallagher, Mr. Martin",male,25.0,0,0,36864,7.7417,,Q
705,0,3,"Hansen, Mr. Henrik Juul",male,26.0,1,0,350025,7.8542,,S
706,0,2,"Morley, Mr. Henry Samuel (""Mr Henry Marshall"")",male,39.0,0,0,250655,26.0,,S
707,1,2,"Kelly, Mrs. Florence ""Fannie""",female,45.0,0,0,223596,13.5,,S
708,1,1,"Calderhead, Mr. Edward Pennington",male,42.0,0,0,PC 17476,26.2875,E24,S
709,1,1,"Cleaver, Miss. Alice",female,22.0,0,0,113781,151.55,,S
710,1,3,"Moubarek, Master. Halim Gonios (""William George"")",male,,1,1,2661,15.2458,,C
711,1,1,"Mayne, Mlle. Berthe Antonine (""Mrs de Villiers"")",female,24.0,0,0,PC 17482,49.5042,C90,C
712,0,1,"Klaber, Mr. Herman",male,,0,0,113028,26.55,C124,S
713,1,1,"Taylor, Mr. Elmer Zebley",male,48.0,1,0,19996,52.0,C126,S
714,0,3,"Larsson, Mr. August Viktor",male,29.0,0,0,7545,9.4833,,S
715,0,2,"Greenberg, Mr. Samuel",male,52.0,0,0,250647,13.0,,S
716,0,3,"Soholt, Mr. Peter Andreas Lauritz Andersen",male,19.0,0,0,348124,7.65,F G73,S
717,1,1,"Endres, Miss. Caroline Louise",female,38.0,0,0,PC 17757,227.525,C45,C
718,1,2,"Troutt, Miss. Edwina Celia ""Winnie""",female,27.0,0,0,34218,10.5,E101,S
719,0,3,"McEvoy, Mr. Michael",male,,0,0,36568,15.5,,Q
720,0,3,"Johnson, Mr. Malkolm Joackim",male,33.0,0,0,347062,7.775,,S
721,1,2,"Harper, Miss. Annie Jessie ""Nina""",female,6.0,0,1,248727,33.0,,S
722,0,3,"Jensen, Mr. Svend Lauritz",male,17.0,1,0,350048,7.0542,,S
723,0,2,"Gillespie, Mr. William Henry",male,34.0,0,0,12233,13.0,,S
724,0,2,"Hodges, Mr. Henry Price",male,50.0,0,0,250643,13.0,,S
725,1,1,"Chambers, Mr. Norman Campbell",male,27.0,1,0,113806,53.1,E8,S
726,0,3,"Oreskovic, Mr. Luka",male,20.0,0,0,315094,8.6625,,S
727,1,2,"Renouf, Mrs. Peter Henry (Lillian Jefferys)",female,30.0,3,0,31027,21.0,,S
728,1,3,"Mannion, Miss. Margareth",female,,0,0,36866,7.7375,,Q
729,0,2,"Bryhl, Mr. Kurt Arnold Gottfrid",male,25.0,1,0,236853,26.0,,S
730,0,3,"Ilmakangas, Miss. Pieta Sofia",female,25.0,1,0,STON/O2. 3101271,7.925,,S
731,1,1,"Allen, Miss. Elisabeth Walton",female,29.0,0,0,24160,211.3375,B5,S
732,0,3,"Hassan, Mr. Houssein G N",male,11.0,0,0,2699,18.7875,,C
733,0,2,"Knight, Mr. Robert J",male,,0,0,239855,0.0,,S
734,0,2,"Berriman, Mr. William John",male,23.0,0,0,28425,13.0,,S
735,0,2,"Troupiansky, Mr. Moses Aaron",male,23.0,0,0,233639,13.0,,S
736,0,3,"Williams, Mr. Leslie",male,28.5,0,0,54636,16.1,,S
737,0,3,"Ford, Mrs. Edward (Margaret Ann Watson)",female,48.0,1,3,W./C. 6608,34.375,,S
738,1,1,"Lesurer, Mr. Gustave J",male,35.0,0,0,PC 17755,512.3292,B101,C
739,0,3,"Ivanoff, Mr. Kanio",male,,0,0,349201,7.8958,,S
740,0,3,"Nankoff, Mr. Minko",male,,0,0,349218,7.8958,,S
741,1,1,"Hawksford, Mr. Walter James",male,,0,0,16988,30.0,D45,S
742,0,1,"Cavendish, Mr. Tyrell William",male,36.0,1,0,19877,78.85,C46,S
743,1,1,"Ryerson, Miss. Susan Parker ""Suzette""",female,21.0,2,2,PC 17608,262.375,B57 B59 B63 B66,C
744,0,3,"McNamee, Mr. Neal",male,24.0,1,0,376566,16.1,,S
745,1,3,"Stranden, Mr. Juho",male,31.0,0,0,STON/O 2. 3101288,7.925,,S
746,0,1,"Crosby, Capt. Edward Gifford",male,70.0,1,1,WE/P 5735,71.0,B22,S
747,0,3,"Abbott, Mr. Rossmore Edward",male,16.0,1,1,C.A. 2673,20.25,,S
748,1,2,"Sinkkonen, Miss. Anna",female,30.0,0,0,250648,13.0,,S
749,0,1,"Marvin, Mr. Daniel Warner",male,19.0,1,0,113773,53.1,D30,S
750,0,3,"Connaghton, Mr. Michael",male,31.0,0,0,335097,7.75,,Q
751,1,2,"Wells, Miss. Joan",female,4.0,1,1,29103,23.0,,S
752,1,3,"Moor, Master. Meier",male,6.0,0,1,392096,12.475,E121,S
753,0,3,"Vande Velde, Mr. Johannes Joseph",male,33.0,0,0,345780,9.5,,S
754,0,3,"Jonkoff, Mr. Lalio",male,23.0,0,0,349204,7.8958,,S
755,1,2,"Herman, Mrs. Samuel (Jane Laver)",female,48.0,1,2,220845,65.0,,S
756,1,2,"Hamalainen, Master. Viljo",male,0.67,1,1,250649,14.5,,S
757,0,3,"Carlsson, Mr. August Sigfrid",male,28.0,0,0,350042,7.7958,,S
758,0,2,"Bailey, Mr. Percy Andrew",male,18.0,0,0,29108,11.5,,S
759,0,3,"Theobald, Mr. Thomas Leonard",male,34.0,0,0,363294,8.05,,S
760,1,1,"Rothes, the Countess. of (Lucy Noel Martha Dyer-Edwards)",female,33.0,0,0,110152,86.5,B77,S
761,0,3,"Garfirth, Mr. John",male,,0,0,358585,14.5,,S
762,0,3,"Nirva, Mr. Iisakki Antino Aijo",male,41.0,0,0,SOTON/O2 3101272,7.125,,S
763,1,3,"Barah, Mr. Hanna Assi",male,20.0,0,0,2663,7.2292,,C
764,1,1,"Carter, Mrs. William Ernest (Lucile Polk)",female,36.0,1,2,113760,120.0,B96 B98,S
765,0,3,"Eklund, Mr. Hans Linus",male,16.0,0,0,347074,7.775,,S
766,1,1,"Hogeboom, Mrs. John C (Anna Andrews)",female,51.0,1,0,13502,77.9583,D11,S
767,0,1,"Brewe, Dr. Arthur Jackson",male,,0,0,112379,39.6,,C
768,0,3,"Mangan, Miss. Mary",female,30.5,0,0,364850,7.75,,Q
769,0,3,"Moran, Mr. Daniel J",male,,1,0,371110,24.15,,Q
770,0,3,"Gronnestad, Mr. Daniel Danielsen",male,32.0,0,0,8471,8.3625,,S
771,0,3,"Lievens, Mr. Rene Aime",male,24.0,0,0,345781,9.5,,S
772,0,3,"Jensen, Mr. Niels Peder",male,48.0,0,0,350047,7.8542,,S
773,0,2,"Mack, Mrs. (Mary)",female,57.0,0,0,S.O./P.P. 3,10.5,E77,S
774,0,3,"Elias, Mr. Dibo",male,,0,0,2674,7.225,,C
775,1,2,"Hocking, Mrs. Elizabeth (Eliza Needs)",female,54.0,1,3,29105,23.0,,S
776,0,3,"Myhrman, Mr. Pehr Fabian Oliver Malkolm",male,18.0,0,0,347078,7.75,,S
777,0,3,"Tobin, Mr. Roger",male,,0,0,383121,7.75,F38,Q
778,1,3,"Emanuel, Miss. Virginia Ethel",female,5.0,0,0,364516,12.475,,S
779,0,3,"Kilgannon, Mr. Thomas J",male,,0,0,36865,7.7375,,Q
780,1,1,"Robert, Mrs. Edward Scott (Elisabeth Walton McMillan)",female,43.0,0,1,24160,211.3375,B3,S
781,1,3,"Ayoub, Miss. Banoura",female,13.0,0,0,2687,7.2292,,C
782,1,1,"Dick, Mrs. Albert Adrian (Vera Gillespie)",female,17.0,1,0,17474,57.0,B20,S
783,0,1,"Long, Mr. Milton Clyde",male,29.0,0,0,113501,30.0,D6,S
784,0,3,"Johnston, Mr. Andrew G",male,,1,2,W./C. 6607,23.45,,S
785,0,3,"Ali, Mr. William",male,25.0,0,0,SOTON/O.Q. 3101312,7.05,,S
786,0,3,"Harmer, Mr. Abraham (David Lishin)",male,25.0,0,0,374887,7.25,,S
787,1,3,"Sjoblom, Miss. Anna Sofia",female,18.0,0,0,3101265,7.4958,,S
788,0,3,"Rice, Master. George Hugh",male,8.0,4,1,382652,29.125,,Q
789,1,3,"Dean, Master. Bertram Vere",male,1.0,1,2,C.A. 2315,20.575,,S
790,0,1,"Guggenheim, Mr. Benjamin",male,46.0,0,0,PC 17593,79.2,B82 B84,C
791,0,3,"Keane, Mr. Andrew ""Andy""",male,,0,0,12460,7.75,,Q
792,0,2,"Gaskell, Mr. Alfred",male,16.0,0,0,239865,26.0,,S
793,0,3,"Sage, Miss. Stella Anna",female,,8,2,CA. 2343,69.55,,S
794,0,1,"Hoyt, Mr. William Fisher",male,,0,0,PC 17600,30.6958,,C
795,0,3,"Dantcheff, Mr. Ristiu",male,25.0,0,0,349203,7.8958,,S
796,0,2,"Otter, Mr. Richard",male,39.0,0,0,28213,13.0,,S
797,1,1,"Leader, Dr. Alice (Farnham)",female,49.0,0,0,17465,25.9292,D17,S
798,1,3,"Osman, Mrs. Mara",female,31.0,0,0,349244,8.6833,,S
799,0,3,"Ibrahim Shawah, Mr. Yousseff",male,30.0,0,0,2685,7.2292,,C
800,0,3,"Van Impe, Mrs. Jean Baptiste (Rosalie Paula Govaert)",female,30.0,1,1,345773,24.15,,S
801,0,2,"Ponesell, Mr. Martin",male,34.0,0,0,250647,13.0,,S
802,1,2,"Collyer, Mrs. Harvey (Charlotte Annie Tate)",female,31.0,1,1,C.A. 31921,26.25,,S
803,1,1,"Carter, Master. William Thornton II",male,11.0,1,2,113760,120.0,B96 B98,S
804,1,3,"Thomas, Master. Assad Alexander",male,0.42,0,1,2625,8.5167,,C
805,1,3,"Hedman, Mr. Oskar Arvid",male,27.0,0,0,347089,6.975,,S
806,0,3,"Johansson, Mr. Karl Johan",male,31.0,0,0,347063,7.775,,S
807,0,1,"Andrews, Mr. Thomas Jr",male,39.0,0,0,112050,0.0,A36,S
808,0,3,"Pettersson, Miss. Ellen Natalia",female,18.0,0,0,347087,7.775,,S
809,0,2,"Meyer, Mr. August",male,39.0,0,0,248723,13.0,,S
810,1,1,"Chambers, Mrs. Norman Campbell (Bertha Griggs)",female,33.0,1,0,113806,53.1,E8,S
811,0,3,"Alexander, Mr. William",male,26.0,0,0,3474,7.8875,,S
812,0,3,"Lester, Mr. James",male,39.0,0,0,A/4 48871,24.15,,S
813,0,2,"Slemen, Mr. Richard James",male,35.0,0,0,28206,10.5,,S
814,0,3,"Andersson, Miss. Ebba Iris Alfrida",female,6.0,4,2,347082,31.275,,S
815,0,3,"Tomlin, Mr. Ernest Portage",male,30.5,0,0,364499,8.05,,S
816,0,1,"Fry, Mr. Richard",male,,0,0,112058,0.0,B102,S
817,0,3,"Heininen, Miss. Wendla Maria",female,23.0,0,0,STON/O2. 3101290,7.925,,S
818,0,2,"Mallet, Mr. Albert",male,31.0,1,1,S.C./PARIS 2079,37.0042,,C
819,0,3,"Holm, Mr. John Fredrik Alexander",male,43.0,0,0,C 7075,6.45,,S
820,0,3,"Skoog, Master. Karl Thorsten",male,10.0,3,2,347088,27.9,,S
821,1,1,"Hays, Mrs. Charles Melville (Clara Jennings Gregg)",female,52.0,1,1,12749,93.5,B69,S
822,1,3,"Lulic, Mr. Nikola",male,27.0,0,0,315098,8.6625,,S
823,0,1,"Reuchlin, Jonkheer. John George",male,38.0,0,0,19972,0.0,,S
824,1,3,"Moor, Mrs. (Beila)",female,27.0,0,1,392096,12.475,E121,S
825,0,3,"Panula, Master. Urho Abraham",male,2.0,4,1,3101295,39.6875,,S
826,0,3,"Flynn, Mr. John",male,,0,0,368323,6.95,,Q
827,0,3,"Lam, Mr. Len",male,,0,0,1601,56.4958,,S
828,1,2,"Mallet, Master. Andre",male,1.0,0,2,S.C./PARIS 2079,37.0042,,C
829,1,3,"McCormack, Mr. Thomas Joseph",male,,0,0,367228,7.75,,Q
830,1,1,"Stone, Mrs. George Nelson (Martha Evelyn)",female,62.0,0,0,113572,80.0,B28,
831,1,3,"Yasbeck, Mrs. Antoni (Selini Alexander)",female,15.0,1,0,2659,14.4542,,C
832,1,2,"Richards, Master. George Sibley",male,0.83,1,1,29106,18.75,,S
833,0,3,"Saad, Mr. Amin",male,,0,0,2671,7.2292,,C
834,0,3,"Augustsson, Mr. Albert",male,23.0,0,0,347468,7.8542,,S
835,0,3,"Allum, Mr. Owen George",male,18.0,0,0,2223,8.3,,S
836,1,1,"Compton, Miss. Sara Rebecca",female,39.0,1,1,PC 17756,83.1583,E49,C
837,0,3,"Pasic, Mr. Jakob",male,21.0,0,0,315097,8.6625,,S
838,0,3,"Sirota, Mr. Maurice",male,,0,0,392092,8.05,,S
839,1,3,"Chip, Mr. Chang",male,32.0,0,0,1601,56.4958,,S
840,1,1,"Marechal, Mr. Pierre",male,,0,0,11774,29.7,C47,C
841,0,3,"Alhomaki, Mr. Ilmari Rudolf",male,20.0,0,0,SOTON/O2 3101287,7.925,,S
842,0,2,"Mudd, Mr. Thomas Charles",male,16.0,0,0,S.O./P.P. 3,10.5,,S
843,1,1,"Serepeca, Miss. Augusta",female,30.0,0,0,113798,31.0,,C
844,0,3,"Lemberopolous, Mr. Peter L",male,34.5,0,0,2683,6.4375,,C
845,0,3,"Culumovic, Mr. Jeso",male,17.0,0,0,315090,8.6625,,S
846,0,3,"Abbing, Mr. Anthony",male,42.0,0,0,C.A. 5547,7.55,,S
847,0,3,"Sage, Mr. Douglas Bullen",male,,8,2,CA. 2343,69.55,,S
848,0,3,"Markoff, Mr. Marin",male,35.0,0,0,349213,7.8958,,C
849,0,2,"Harper, Rev. John",male,28.0,0,1,248727,33.0,,S
850,1,1,"Goldenberg, Mrs. Samuel L (Edwiga Grabowska)",female,,1,0,17453,89.1042,C92,C
851,0,3,"Andersson, Master. Sigvard Harald Elias",male,4.0,4,2,347082,31.275,,S
852,0,3,"Svensson, Mr. Johan",male,74.0,0,0,347060,7.775,,S
853,0,3,"Boulos, Miss. Nourelain",female,9.0,1,1,2678,15.2458,,C
854,1,1,"Lines, Miss. Mary Conover",female,16.0,0,1,PC 17592,39.4,D28,S
855,0,2,"Carter, Mrs. Ernest Courtenay (Lilian Hughes)",female,44.0,1,0,244252,26.0,,S
856,1,3,"Aks, Mrs. Sam (Leah Rosen)",female,18.0,0,1,392091,9.35,,S
857,1,1,"Wick, Mrs. George Dennick (Mary Hitchcock)",female,45.0,1,1,36928,164.8667,,S
858,1,1,"Daly, Mr. Peter Denis ",male,51.0,0,0,113055,26.55,E17,S
859,1,3,"Baclini, Mrs. Solomon (Latifa Qurban)",female,24.0,0,3,2666,19.2583,,C
860,0,3,"Razi, Mr. Raihed",male,,0,0,2629,7.2292,,C
861,0,3,"Hansen, Mr. Claus Peter",male,41.0,2,0,350026,14.1083,,S
862,0,2,"Giles, Mr. Frederick Edward",male,21.0,1,0,28134,11.5,,S
863,1,1,"Swift, Mrs. Frederick Joel (Margaret Welles Barron)",female,48.0,0,0,17466,25.9292,D17,S
864,0,3,"Sage, Miss. Dorothy Edith ""Dolly""",female,,8,2,CA. 2343,69.55,,S
865,0,2,"Gill, Mr. John William",male,24.0,0,0,233866,13.0,,S
866,1,2,"Bystrom, Mrs. (Karolina)",female,42.0,0,0,236852,13.0,,S
867,1,2,"Duran y More, Miss. Asuncion",female,27.0,1,0,SC/PARIS 2149,13.8583,,C
868,0,1,"Roebling, Mr. Washington Augustus II",male,31.0,0,0,PC 17590,50.4958,A24,S
869,0,3,"van Melkebeke, Mr. Philemon",male,,0,0,345777,9.5,,S
870,1,3,"Johnson, Master. Harold Theodor",male,4.0,1,1,347742,11.1333,,S
871,0,3,"Balkic, Mr. Cerin",male,26.0,0,0,349248,7.8958,,S
872,1,1,"Beckwith, Mrs. Richard Leonard (Sallie Monypeny)",female,47.0,1,1,11751,52.5542,D35,S
873,0,1,"Carlsson, Mr. Frans Olof",male,33.0,0,0,695,5.0,B51 B53 B55,S
874,0,3,"Vander Cruyssen, Mr. Victor",male,47.0,0,0,345765,9.0,,S
875,1,2,"Abelson, Mrs. Samuel (Hannah Wizosky)",female,28.0,1,0,P/PP 3381,24.0,,C
876,1,3,"Najib, Miss. Adele Kiamie ""Jane""",female,15.0,0,0,2667,7.225,,C
877,0,3,"Gustafsson, Mr. Alfred Ossian",male,20.0,0,0,7534,9.8458,,S
878,0,3,"Petroff, Mr. Nedelio",male,19.0,0,0,349212,7.8958,,S
879,0,3,"Laleff, Mr. Kristo",male,,0,0,349217,7.8958,,S
880,1,1,"Potter, Mrs. Thomas Jr (Lily Alexenia Wilson)",female,56.0,0,1,11767,83.1583,C50,C
881,1,2,"Shelley, Mrs. William (Imanita Parrish Hall)",female,25.0,0,1,230433,26.0,,S
882,0,3,"Markun, Mr. Johann",male,33.0,0,0,349257,7.8958,,S
883,0,3,"Dahlberg, Miss. Gerda Ulrika",female,22.0,0,0,7552,10.5167,,S
884,0,2,"Banfield, Mr. Frederick James",male,28.0,0,0,C.A./SOTON 34068,10.5,,S
885,0,3,"Sutehall, Mr. Henry Jr",male,25.0,0,0,SOTON/OQ 392076,7.05,,S
886,0,3,"Rice, Mrs. William (Margaret Norton)",female,39.0,0,5,382652,29.125,,Q
887,0,2,"Montvila, Rev. Juozas",male,27.0,0,0,211536,13.0,,S
888,1,1,"Graham, Miss. Margaret Edith",female,19.0,0,0,112053,30.0,B42,S
889,0,3,"Johnston, Miss. Catherine Helen ""Carrie""",female,,1,2,W./C. 6607,23.45,,S
890,1,1,"Behr, Mr. Karl Howell",male,26.0,0,0,111369,30.0,C148,C
891,0,3,"Dooley, Mr. Patrick",male,32.0,0,0,370376,7.75,,Q
*
���� e0b9dd69e1cb48e9c0952d84b1612bcc
�`
Bsetup_yes/geospatial/national_highway/national_highway_weather.sql�_/*=====================================================================================================================================
Create a warehouse to run the queries. 

Create database/schema + set context for the session. 
=====================================================================================================================================*/ 
create or replace warehouse my_compute_warehouse
warehouse_size = small 
auto_suspend = 30
comment = 'Create a warehouse to execute below queries';

use warehouse my_compute_warehouse;

create database if not exists demo;
use database demo; 
create schema if not exists demo.geospatial; 
use schema geospatial;

/*=====================================================================================================================================
Create Snowflake Internal Stage as a landing spot for geojson files. 
=====================================================================================================================================*/
create stage if not exists demo.geospatial.my_internal_stage
directory = (enable = true)
comment = 'stage for my geojson files';

/*=====================================================================================================================================
IMPORTANT: 
Manually go and upload the geojson files (downloaded from the repo) to the stage we just created. In a production environment, this wouldn't be manually and the files would be automatically put in the Internal Stage or in the Cloud Bucket (S3, Blob, GCP Cloud Storage) that would be referenced by an External Stage. 

You can upload them to the stage by navigating to the stage (Catalog --> Database Explorer --> Navigate to stage location --> +Files in top right)
=====================================================================================================================================*/

/*=====================================================================================================================================
Create a destination table to ingest the geojson files. We're going to load the raw data, then transform. 
=====================================================================================================================================*/
create or replace table demo.geospatial.data_staging (
raw_data variant 
);

/*=====================================================================================================================================
Copy the data from the stage to the destination table. In a production environment, this would be done by executing a task to run the 
command, or alternatively by settin up Snowpipe to automatically ingest new files as they land into the destination table. 
=====================================================================================================================================*/
COPY INTO demo.geospatial.data_staging 
FROM @demo.geospatial.my_internal_stage/
FILE_FORMAT = (TYPE = 'JSON');

/*=====================================================================================================================================
Verify data was loaded and table has rows. NOTE: you cannot view data as it's >16mb since each row json is >16mb. 
(Snowsight can store 128mb in variant column, but only view 16mb from query results in Snowsight UI)
=====================================================================================================================================*/
select count(*) 
from demo.geospatial.data_staging;

select *
from demo.geospatial.data_staging;

/*=====================================================================================================================================
Query flatten data so it can be viewed in the results. 
=====================================================================================================================================*/
SELECT 
    b.value:geometry::variant as geometry_data,
    b.value:properties::variant as properties
FROM demo.geospatial.data_staging as a,
LATERAL Flatten(input => a.raw_data:features) as b
;

/*=====================================================================================================================================
Create a table to store the results of the flattened data, with properties of interest. 
=====================================================================================================================================*/
create or replace table demo.geospatial.national_highway_system as (
SELECT 
    b.value:properties.OBJECTID::int as object_id,
    b.value:properties.FILE_NAME::varchar as file_name,
    b.value:properties.MILES::numeric(38,2) as miles,
    b.value:properties.AADT::int as average_annual_daily_traffic,
    b.value:properties.SPEED_LIMI::int as speed_limit,
    b.value:properties.YEAR::int as year,
    b.value:properties.SIGN1::varchar as sign1,
    TO_GEOGRAPHY(b.value:geometry) as geography_linestring, --creates a GEOGRAPHY data type
    ST_ASGEOJSON(GEOGRAPHY_LINESTRING) as geojson, --creates a OBJECT data type
    b.value::variant as raw_json
FROM demo.geospatial.data_staging as a,
LATERAL Flatten(input => a.raw_data:features) b
);

/*=====================================================================================================================================
View results
=====================================================================================================================================*/
select * from demo.geospatial.national_highway_system;

/*=====================================================================================================================================
IMPORTANT: Go get marketplace weather data. Keep the database name as ACCUWEATHERS_HISTORICAL_WEATHER_DATA_SAMPLE. Grant it to PUBLIC 
role to avoid any data access issues. 

https://app.snowflake.com/marketplace/listing/GZSTZ745B6V/accuweather%C2%AE-data-suite-sample-of-accuweather-s-historical-weather-data?search=accuweather&originTab=provider&providerName=AccuWeather%2525C2%2525AE%20Data%20Suite%20&profileGlobalName=GZSTZ745B56
=====================================================================================================================================*/

/*=====================================================================================================================================
Explore shared weather data. 
=====================================================================================================================================*/
SELECT 
    LOCATION_NAME AS CITY_NAME,
    LATITUDE,
    LONGITUDE,
    DATETIME,
    DATE_PART('HH',DATETIME) as Hour_of_Day,
    HUMIDITY_RELATIVE,
    MINUTES_OF_PRECIPITATION,
    RAIN_LWE,
    TEMPERATURE,
    WIND_GUST,
    WIND_SPEED,
    *
--FROM ACCUWEATHERS_HISTORICAL_WEATHER_DATA_SAMPLE.HISTORICAL.TOP_CITY_HOURLY_IMPERIAL;
FROM ACCUWEATHERS_HISTORICAL_WEATHER_DATA_SAMPLE.PUBLIC.VW_CITY_HOURLY_IMPERIAL_V1_0;

/*=====================================================================================================================================
We now want to take all our roadway linstrings, and only return those roadways where we have weather data within a 10 miles distance of 
the city's geopoint. In other words, we only want to analyze the roadways were we have weather data. This requires a geojoin. 
=====================================================================================================================================*/
create or replace table demo.geospatial.national_highway_system_subset AS (
with distinct_cities as ( --returns 50 rows
    SELECT DISTINCT LOCATION_NAME AS CITY_NAME, LATITUDE, LONGITUDE
    FROM ACCUWEATHERS_HISTORICAL_WEATHER_DATA_SAMPLE.PUBLIC.VW_CITY_HOURLY_IMPERIAL_V1_0
)
select 
    c.city_name,
    c.latitude,
    c.longitude,        
    h.*
from 
    distinct_cities as c 
    inner join demo.geospatial.national_highway_system as h  --(>22M checks)
    ON ST_DWITHIN( --Geojoin
        ST_POINT(c.LONGITUDE, c.LATITUDE),
        h.GEOGRAPHY_LINESTRING,
        16093.4)  -- 10 miles in meters
);

/*=====================================================================================================================================
View results. 

NOTE: This table is used in the Streamlit application for visualization. No further queries are needed to get the streamlit app running.
=====================================================================================================================================*/
select * from demo.geospatial.national_highway_system_subset;


/*=====================================================================================================================================
STOP HERE. EVERYTHING ABOVE HERE IS ONLY CODE REQUIRED FOR STREAMLIT APPLICATION. 

BELOW QUERIES ARE FOR AD HOC ANALYSIS. THESE ARE FOR DEMONSTRATION PURPOSES AND NOT TIED TO THE STREAMLIT APPLICATION.
=====================================================================================================================================*/


/*=====================================================================================================================================
Run a query to see how many intersections each city has based on available geojson linestrings in the dataset.
=====================================================================================================================================*/
alter warehouse my_compute_warehouse set warehouse_size = medium;

with distinct_cities as ( --returns 50 rows
    SELECT DISTINCT LOCATION_NAME AS CITY_NAME, LATITUDE, LONGITUDE
    FROM ACCUWEATHERS_HISTORICAL_WEATHER_DATA_SAMPLE.PUBLIC.VW_CITY_HOURLY_IMPERIAL_V1_0
)

select 
    c.city_name, 
    count(*) as intersection_cnt
from 
    demo.geospatial.national_highway_system as t1
inner join demo.geospatial.national_highway_system as t2
    ON st_intersects(t1.geography_linestring, t2.geography_linestring)
    and t1.object_id <> t2.object_id
inner join distinct_cities as c
    ON ST_DWITHIN( --Geojoin
    ST_POINT(c.LONGITUDE, c.LATITUDE),
    t1.GEOGRAPHY_LINESTRING,
    16093.4)  -- 10 miles in meters
group by 
    c.city_name
order by intersection_cnt desc;

/*=====================================================================================================================================
Were there any cities that had rain on the sample weather? How many roadways were impacted by rainfall? Break out rainfall by hour. 

aggregate weather per city/hour first, then join to roadways, so precipitation is not 
multiplied by the number of nearby segments. roadway_segments_impacted is the distinct count of segments within 20 miles.
=====================================================================================================================================*/
with rain as (
    select 
        location_name as city_name,
        latitude,
        longitude,
        date_part('hour', datetime) as hour,
        avg(minutes_of_rain)::int as minutes_of_rain,
        cast(sum(precipitation_lwe) as numeric(38,2)) as total_precipitation,
        cast(avg(temperature) as numeric(38,2)) as avg_temperature
    from 
        ACCUWEATHERS_HISTORICAL_WEATHER_DATA_SAMPLE.PUBLIC.VW_CITY_HOURLY_IMPERIAL_V1_0
    where 
        precipitation_type = 1 --Rain
    group by 
        location_name, latitude, longitude, date_part('hour', datetime)
)
select 
    r.city_name,
    r.hour,
    r.minutes_of_rain,
    r.total_precipitation,
    r.avg_temperature,
    count(distinct h.object_id) as roadway_segments_impacted
from 
    rain as r
    inner join demo.geospatial.national_highway_system as h
    ON ST_DWITHIN( --Geojoin
        ST_POINT(r.longitude, r.latitude),
        h.geography_linestring,
        32186.9)  -- 20 miles in meters
group by 
    r.city_name, r.hour, r.minutes_of_rain, r.total_precipitation, r.avg_temperature
order by 
    city_name,
    hour
        ;

/*=====================================================================================================================================
End
=====================================================================================================================================*/*
ƙ�� 081137d8e28ebb7850b68b6389d74991
�C
:setup_no/transformations/dynamic_tables/dynamic_tables.sql�B/******************************************************************************************
 Pre-Demo Cleanup - before demo. Kept objects for demo purposes.
*******************************************************************************************/
CREATE DATABASE IF NOT EXISTS DEMO;
CREATE SCHEMA IF NOT EXISTS DEMO.DT_DEMO;
USE DATABASE DEMO;
USE SCHEMA DEMO.DT_DEMO;

--USE WAREHOUSE WH_SMALL; 
USE WAREHOUSE WH_XS;

DROP DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.CUMULATIVE_PURCHASES;
DROP DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.customer_orders;
DROP DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.PRODUCT_INVENTORY_ALERT;
DROP DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.SALES_REPORT;

DROP TABLE IF EXISTS DEMO.DT_DEMO.CUSTOMERS;
DROP TABLE IF EXISTS DEMO.DT_DEMO.PRODUCT_INVENTORY;
DROP TABLE IF EXISTS DEMO.DT_DEMO.ORDERS;

-- Create tables and insert records. Via User Defined Table Functions (UDTFs)
create or replace transient table demo.dt_demo.customers as 
select * from table(demo.dt_demo.generate_customer_data(1000)) order by 1;

create or replace transient table demo.dt_demo.product_inventory as 
select * from table(demo.dt_demo.generate_product_inventory_data(30)) order by 1;

create or replace transient table demo.dt_demo.orders as 
select * from table(demo.dt_demo.generate_sales_data(5000));

/******************************************************************************************
 BASE TABLES 
*******************************************************************************************/

-- customer information table, each customer has spending limits
select * from demo.dt_demo.customers order by cust_id;

-- product stock table, each product has stock level from fulfilment day

select * from demo.dt_demo.product_inventory;

-- sales data for products purchsaed online by various customers
select * from demo.dt_demo.orders;

select 
    sales_data:order_id::number as order_id,
    sales_data:custid::number as custid,
    sales_data:purchase.product_id::number as prodid,
    sales_data:purchase.quantity::number as quantity,
    sales_data:purchase.order_total::number(10,2) as order_total,
    sales_data:purchase.purchase_date::date as purchase_date
from demo.dt_demo.orders;


/******************************************************************************************
 Combine customer and sales data. 
*******************************************************************************************/
CREATE OR REPLACE DYNAMIC TABLE demo.dt_demo.customer_orders
    LAG='DOWNSTREAM'
    WAREHOUSE= wh_xs
    REFRESH_MODE = INCREMENTAL
AS
select 
    s.sales_data:order_id::number as order_id,
    c.cust_id as customer_id,
    c.customer_name,
    c.region, 
    s.sales_data:purchase.product_id::number as product_id,
    s.sales_data:purchase.quantity::number as quantity,
    s.sales_data:purchase.order_total::number(10,2) as order_total,
    s.sales_data:purchase.purchase_date::date as purchase_date
from 
    demo.dt_demo.customers as c 
    join demo.dt_demo.orders as s
        on c.cust_id = s.sales_data:custid::number;
;

-- quick check
select * from demo.dt_demo.customer_orders;
select count(*) from demo.dt_demo.customer_orders;


/******************************************************************************************
 Create a sales report by adding in product information.  
*******************************************************************************************/
CREATE OR REPLACE DYNAMIC TABLE demo.dt_demo.sales_report
    LAG = '1 MINUTE'
    WAREHOUSE = wh_xs
    REFRESH_MODE = INCREMENTAL
AS
    SELECT
        t1.customer_id,
        t1.customer_name, 
        t1.order_id,
        t1.product_id,
        p.product_name,
        t1.order_total,
        t1.quantity,
        (t1.order_total/t1.quantity) as unitsalesprice,
        t1.purchase_date,
        DATEDIFF(DAY,LAG(t1.purchase_date) OVER (PARTITION BY t1.customer_id ORDER BY t1.purchase_date ASC, t1.order_id ASC),t1.purchase_date) AS days_since_last_purchase,
        t1.customer_id || '-' || t1.product_id  || '-' || t1.purchase_date AS CUSTOMER_SK,
    FROM 
        demo.dt_demo.customer_orders as t1 --Dynamic Table
        INNER JOIN demo.dt_demo.product_inventory as p --Base Table
            ON t1.product_id = p.product_id      
;

select * from demo.dt_demo.sales_report; --5,000

-- Add new records
insert into demo.dt_demo.orders select * from table(demo.dt_demo.generate_sales_data(2000));

select count(*) from demo.dt_demo.sales_report;

/******************************************************************************************
 Create a table that aggregates sales by customer + month.  
*******************************************************************************************/
CREATE OR REPLACE DYNAMIC TABLE demo.dt_demo.cumulative_purchases
    LAG = '1 MINUTE'
    WAREHOUSE = wh_xs
    REFRESH_MODE = INCREMENTAL
AS
    SELECT  
        a.customer_id,
        a.customer_name,
        SUM(a.order_total) AS total_sales,
        COUNT(a.CUSTOMER_SK) AS total_orders, 
        COUNT(DISTINCT a.PRODUCT_ID) AS distinct_products,
    FROM 
        demo.dt_demo.sales_report AS a --Dynamic Tables
    WHERE a.purchase_date >= dateadd('mm', -6, getdate())
    GROUP BY  
        a.customer_id,
        a.customer_name
;

SELECT 
    customer_name, 
    total_sales,
    total_orders,
    distinct_products
FROM  
    demo.dt_demo.cumulative_purchases 
ORDER BY 
    total_sales desc 
LIMIT 15
;

/******************************************************************************************
 Create a table to quickly check our product inventory. (create an alert off this table.)
*******************************************************************************************/
CREATE OR REPLACE DYNAMIC TABLE DEMO.DT_DEMO.PRODUCT_INVENTORY_ALERT
    LAG = '1 MINUTE'
    WAREHOUSE = wh_xs
    ROW_TIMESTAMP = TRUE
AS
    SELECT 
        S.PRODUCT_ID, 
        S.PRODUCT_NAME,
        S.PURCHASE_DATE AS LATEST_SALES_DATE,
        P.STOCK AS BEGINING_STOCK,
        SUM(S.QUANTITY) OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE) AS TOTALUNITSOLD, 
        (P.STOCK - TOTALUNITSOLD) AS UNITSLEFT,
        ROUND(((P.STOCK - TOTALUNITSOLD)/P.STOCK) *100,2) PERCENT_UNITLEFT
    FROM 
        DEMO.DT_DEMO.SALES_REPORT AS S --Dynamic Table
        JOIN DEMO.DT_DEMO.PRODUCT_INVENTORY AS p --Base Table
            ON S.PRODUCT_ID = p.PRODUCT_ID
    QUALIFY ROW_NUMBER() OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE DESC) = 1
;


CREATE OR REPLACE  TABLE DEMO.DT_DEMO.PRODUCT_INVENTORY_ALERT_2
AS
    SELECT 
        S.PRODUCT_ID, 
        S.PRODUCT_NAME,
        S.PURCHASE_DATE AS LATEST_SALES_DATE,
        P.STOCK AS BEGINING_STOCK,
        SUM(S.QUANTITY) OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE) AS TOTALUNITSOLD, 
        (P.STOCK - TOTALUNITSOLD) AS UNITSLEFT,
        ROUND(((P.STOCK - TOTALUNITSOLD)/P.STOCK) *100,2) PERCENT_UNITLEFT
    FROM 
        DEMO.DT_DEMO.SALES_REPORT AS S --Dynamic Table
        JOIN DEMO.DT_DEMO.PRODUCT_INVENTORY AS p --Base Table
            ON S.PRODUCT_ID = p.PRODUCT_ID
    QUALIFY ROW_NUMBER() OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE DESC) = 1
;

select * from DEMO.DT_DEMO.PRODUCT_INVENTORY_ALERT_2;

-- check products with low inventory and alert
select 
    *, 
    METADATA$ROW_LAST_COMMIT_TIME AS ROW_CREATION_TIME,
from DEMO.DT_DEMO.PRODUCT_INVENTORY_ALERT 
--where percent_unitleft < 10
order by unitsleft;

-- Add new records
insert into demo.dt_demo.orders select * from table(demo.dt_demo.generate_sales_data(2000));

/******************************************************************************************
 END
*******************************************************************************************/

/******************************************************************************************
 Cleanup - leave object for doing demos without running code. 
*******************************************************************************************/
ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.CUMULATIVE_PURCHASES SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.customer_orders SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.PROD_INV_ALERT SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.SALES_REPORT SUSPEND; 

-- ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.CUMULATIVE_PURCHASES RESUME;
-- ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.customer_orders RESUME;
-- ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.PROD_INV_ALERT RESUME;
-- ALTER DYNAMIC TABLE IF EXISTS DEMO.DT_DEMO.SALES_REPORT RESUME; 

*
���� 8cc676b7816e9f5d5cd04e0d79720274
�
setup_no/scale_up_tpch.sql�

create or replace warehouse my_compute_warehouse
warehouse_size = xsmall 
auto_suspend = 30
comment = 'Create a warehouse to execute below queries';

use warehouse my_compute_warehouse;

--alter warehouse my_compute_warehouse set warehouse_size = small; 
--alter warehouse my_compute_warehouse set warehouse_size = medium; 

/*========================================================================================================
NOTE: The TPC-H dataset is a standard benchmark for evaluating performance of analytical query engines. 
The snowflake_sample_data tpch data is shared by default to all Snowflake accounts. 
=========================================================================================================*/
use schema snowflake_sample_data.tpch_sf100;   --tpch_sf10 | tpch_sf100 | tpch_sf1000

alter session set use_cached_result = FALSE;

select count(*)
from lineitem;

select
       l_returnflag,
       l_linestatus,
       sum(l_quantity) as sum_qty,
       sum(l_extendedprice) as sum_base_price,
       sum(l_extendedprice * (1-l_discount)) as sum_disc_price,
       sum(l_extendedprice * (1-l_discount) * (1+l_tax)) as sum_charge,
       avg(l_quantity) as avg_qty,
       avg(l_extendedprice) as avg_price,
       avg(l_discount) as avg_disc,
       count(*) as count_order
 from
       lineitem
 where
       l_shipdate <= dateadd(day, -90, to_date('1998-12-01'))
 group by
       l_returnflag,
       l_linestatus
 order by
       l_returnflag,
       l_linestatus;





--cleanup
drop warehouse if exists my_compute_warehouse;




       *
Ȍ�� 5db8e86a6ce284bb27576cfe206ac0f9
�b
:setup_yes/ingestion/copy_snowpipe/fdn/fdn_load_titanic.sql�a
/***********************************************************************
DEMO: Ingesting data into Snowflake via Cloud Bucket (S3) and setting up
Snowpipe or Tasks for automated data ingestion. 

Flow: Basic COPY INTO -> Snowpipe -> Infer Schema + Schema Evolution -> Query Stage Directly
************************************************************************/

/***********************************************************************
 SET CONTEXT, CREATE STAGE, CREATE FILE FORMAT 
************************************************************************/
USE ROLE ACCOUNTADMIN; 

CREATE DATABASE IF NOT EXISTS ETL_TESTING;
CREATE SCHEMA IF NOT EXISTS ETL_TESTING.CLOUDBUCKET;

USE DATABASE ETL_TESTING;
USE SCHEMA CLOUDBUCKET; 

CREATE OR REPLACE STAGE s3_stage
  STORAGE_INTEGRATION = capstone_timjones_storageintegration
  URL = 's3://capstone-timjones/';

CREATE OR REPLACE FILE FORMAT my_parquet_file_format
TYPE = 'PARQUET';

list @s3_stage/etl_testing/copy_into_snowpipe/;

/***********************************************************************
OPTION 1: BASIC COPY INTO
************************************************************************/
/***********************************************************************
  Create table, load data with COPY INTO, and query.
  Uses INCLUDE_METADATA to capture file-level audit info automatically.
************************************************************************/

CREATE OR REPLACE TABLE titanic_1 (
    data VARIANT
);

COPY INTO titanic_1
    FROM @s3_stage/etl_testing/copy_into_snowpipe/
    PATTERN = '.*\.parquet$'
    FILE_FORMAT = (TYPE = 'PARQUET')
;

SELECT COUNT(*) AS rows_loaded FROM titanic_1;

SELECT *
FROM titanic_1;

SELECT 
     Data:Age::numeric(38,2) AS Age
    ,Data:Cabin::varchar AS Cabin
    ,Data:Embarked::varchar AS Embarked
    ,Data:Fare::numeric(38,2) AS Fare
    ,Data:Name::varchar AS Name
    ,Data:Parch::int AS Parch
    ,Data:PassengerId::int AS PassengerId
    ,Data:Pclass::int AS Pclass
    ,Data:Sex::varchar AS Sex
    ,Data:SibSp::int AS SibSp
    ,Data:Survived::int AS Survived
    ,Data:Ticket::varchar AS Ticket
    ,Data AS Raw_Data 
FROM titanic_1;


/***********************************************************************
OPTION 2: LOAD VIA SNOWPIPE 
************************************************************************/
/***********************************************************************
  Create table, pipe, and validate. Snowpipe auto-ingests new files
  as they land in S3 via SQS event notifications. 
************************************************************************/

CREATE TABLE IF NOT EXISTS titanic_1 (
    data VARIANT
);

CREATE OR REPLACE PIPE pipe_demo
AUTO_INGEST = TRUE
  AS
    COPY INTO titanic_1
    FROM @s3_stage/etl_testing/copy_into_snowpipe/
    PATTERN = '.*\.parquet$'
    FILE_FORMAT = (TYPE = 'PARQUET');

SHOW PIPES;

SELECT "name", "notification_channel" AS sqs_queue
FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

SELECT SYSTEM$PIPE_STATUS('pipe_demo');

/***********************************************************************
  Upload file to S3 bucket. Check that it loaded. Query semi-structured data. 
************************************************************************/

SELECT COUNT(*) AS rows_loaded FROM titanic_1;

SELECT *
FROM titanic_1;

SELECT 
     Data:Age::numeric(38,2) AS Age
    ,Data:Cabin::varchar AS Cabin
    ,Data:Embarked::varchar AS Embarked
    ,Data:Fare::numeric(38,2) AS Fare
    ,Data:Name::varchar AS Name
    ,Data:Parch::int AS Parch
    ,Data:PassengerId::int AS PassengerId
    ,Data:Pclass::int AS Pclass
    ,Data:Sex::varchar AS Sex
    ,Data:SibSp::int AS SibSp
    ,Data:Survived::int AS Survived
    ,Data:Ticket::varchar AS Ticket
    ,Data AS Raw_Data 
FROM titanic_1;

/***********************************************************************
  Materialize flattened data with a Dynamic Table. 
************************************************************************/

CREATE OR REPLACE DYNAMIC TABLE my_table
  TARGET_LAG = '1 minute'
  WAREHOUSE = wh_xs
  REFRESH_MODE = auto
  INITIALIZE = on_create
  COMMENT = 'This is my dynamic table for materializing new data from my table.'
  AS
    SELECT 
         Data:Age::numeric(38,2) AS Age
        ,Data:Cabin::varchar AS Cabin
        ,Data:Embarked::varchar AS Embarked
        ,Data:Fare::numeric(38,2) AS Fare
        ,Data:Name::varchar AS Name
        ,Data:Parch::int AS Parch
        ,Data:PassengerId::int AS PassengerId
        ,Data:Pclass::int AS Pclass
        ,Data:Sex::varchar AS Sex
        ,Data:SibSp::int AS SibSp
        ,Data:Survived::int AS Survived
        ,Data:Ticket::varchar AS Ticket
        ,Data AS Raw_Data 
    FROM titanic_1
  ;

SELECT * 
FROM my_table; 

/***********************************************************************
OPTION 3: INFER SCHEMA, SCHEMA EVOLUTION & TASK-BASED LOADING
  https://docs.snowflake.com/en/user-guide/data-load-schema-evolution

  Use INFER_SCHEMA to auto-create a table from file metadata, then
  enable SCHEMA EVOLUTION so the table adapts as source files change.
  Requires:
    1. ENABLE_SCHEMA_EVOLUTION = TRUE on the table
    2. MATCH_BY_COLUMN_NAME on the COPY INTO
    3. EVOLVE SCHEMA or OWNERSHIP privilege on the table

  Upload all 3 parquet files to S3 first:
    - titanic.parquet            (original - 12 columns)
    - titanic_no_cabin.parquet   (Cabin column removed - 11 columns)
    - titanic_with_city.parquet  (Embarked_City column added - 13 columns)
************************************************************************/

/***********************************************************************
  Step 1: Infer schema and create table from titanic.parquet.
************************************************************************/

SELECT *
  FROM TABLE(
    INFER_SCHEMA(
      LOCATION=>'@s3_stage/etl_testing/copy_into_snowpipe/'
      , FILE_FORMAT=>'my_parquet_file_format'
      , FILES => ( 'titanic.parquet' )
      )
    );

CREATE OR REPLACE TABLE titanic_2
  ENABLE_SCHEMA_EVOLUTION = TRUE
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
      FROM TABLE(
        INFER_SCHEMA(
      LOCATION=>'@s3_stage/etl_testing/copy_into_snowpipe/'
      , FILE_FORMAT=>'my_parquet_file_format'
      , FILES => ( 'titanic.parquet' )
        )
      ));

DESCRIBE TABLE titanic_2;
SELECT * FROM titanic_2;

COPY INTO titanic_2 FROM @s3_stage/etl_testing/copy_into_snowpipe/
  FILES = ( 'titanic.parquet' )
  FILE_FORMAT = (FORMAT_NAME= 'my_parquet_file_format')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

SELECT COUNT(*) AS rows_loaded FROM titanic_2;

SELECT *
FROM titanic_2
ORDER BY "Cabin";

/***********************************************************************
  Step 2: Load a file with a missing column (no Cabin).
  The NOT NULL constraint on Cabin is dropped automatically.
************************************************************************/

--UPLOAD new titanic_no_cabin.parquet to cloud storage before running.
COPY INTO titanic_2 FROM @s3_stage/etl_testing/copy_into_snowpipe/
  FILES = ( 'titanic_no_cabin.parquet' )
  FILE_FORMAT = (FORMAT_NAME= 'my_parquet_file_format')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

SELECT COUNT(*) AS rows_loaded FROM titanic_2;

SELECT *
FROM titanic_2
ORDER BY "Cabin";

/***********************************************************************
  Step 3: Load a file with a new column (Embarked_City).
  The column is automatically added to the table.
************************************************************************/

COPY INTO titanic_2 FROM @s3_stage/etl_testing/copy_into_snowpipe/
  FILES = ( 'titanic_with_city.parquet' )
  FILE_FORMAT = (FORMAT_NAME= 'my_parquet_file_format')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

SELECT COUNT(*) AS rows_loaded FROM titanic_2;

DESCRIBE TABLE titanic_2;

SELECT * FROM titanic_2 ORDER BY Embarked_City;

/***********************************************************************
  Step 4: Automate ongoing loads with a Task.
************************************************************************/
CREATE OR REPLACE TABLE titanic_3 (
    data VARIANT
);

CREATE OR REPLACE TASK load_my_data 
    WAREHOUSE = wh_xs
    SCHEDULE = '30 minutes'
    --SCHEDULE = 'USING CRON 15 8 * * * America/Denver' --Daily at 8:15am
    AS
        COPY INTO titanic_3
        FROM @s3_stage/etl_testing/copy_into_snowpipe/
        PATTERN = '.*\.parquet$'
        FILE_FORMAT = (TYPE = 'PARQUET');

EXECUTE TASK load_my_data;

SELECT *
FROM titanic_3;

SELECT 
     Data:Sex::varchar AS Sex
    ,Data:Embarked_City::varchar as Embarked_City
    ,avg(Data:Age)::numeric(38,1) AS Avg_Age
    ,avg(Data:Fare)::numeric(38,2) AS Avg_Fare
    ,count(*) as row_count
FROM titanic_3
GROUP BY 
    Embarked_City
    ,Sex 
ORDER BY Embarked_City;

/***********************************************************************
OPTION 4: Query stage directly & COPY with transformation.
  Transform, filter, and enrich data inline during the COPY — no
  intermediate staging table needed. Also shows METADATA$ columns
  for file-level audit info.
************************************************************************/

/***********************************************************************
  Step 1: Query the stage directly with CTAS + METADATA$ columns.
************************************************************************/

CREATE OR REPLACE TABLE titanic_4 AS (
SELECT *
FROM 
(
    SELECT 
         METADATA$FILENAME AS FILE_NAME
        ,METADATA$FILE_ROW_NUMBER AS FILE_ROW_NUM
        ,METADATA$FILE_CONTENT_KEY
        ,METADATA$FILE_LAST_MODIFIED AS FILE_LAST_MODIFIED_UTC
        ,t.$1:Age::numeric(38,2) AS Age
        ,t.$1:Cabin::varchar AS Cabin
        ,t.$1:Embarked::varchar AS Embarked
        ,t.$1:Embarked_City::varchar AS Embarked_City
        ,t.$1:Fare::numeric(38,2) AS Fare
        ,t.$1:Name::varchar AS Name
        ,t.$1:Parch::int AS Parch
        ,t.$1:PassengerId::int AS PassengerId
        ,t.$1:Pclass::int AS Pclass
        ,t.$1:Sex::varchar AS Sex
        ,t.$1:SibSp::int AS SibSp
        ,t.$1:Survived::int AS Survived
        ,t.$1:Ticket::varchar AS Ticket
        ,t.$1 AS raw_data
    FROM @s3_stage/etl_testing/copy_into_snowpipe/ 
    (
    PATTERN => '.*\.parquet$',
    file_format => 'my_parquet_file_format'
    ) AS t
)
);

SELECT COUNT(*) AS rows_loaded FROM titanic_4;

SELECT *
FROM titanic_4;

/***********************************************************************
  Step 2: COPY with transformation.
  Use a SELECT subquery to reshape, cast, filter, and derive columns
  inline during the COPY — no need for a separate staging table.
************************************************************************/

CREATE OR REPLACE TABLE titanic_4_transformed (
     PassengerId     INT
    ,Name            VARCHAR
    ,Sex             VARCHAR
    ,Age             NUMERIC(38,2)
    ,Fare            NUMERIC(38,2)
    ,Pclass          INT
    ,Survived        INT
    ,Age_Group       VARCHAR
    ,Fare_Category   VARCHAR
    ,FILE_NAME       VARCHAR
    ,FILE_ROW_NUM    INT
);

COPY INTO titanic_4_transformed
FROM (
    SELECT 
         t.$1:PassengerId::int
        ,t.$1:Name::varchar
        ,t.$1:Sex::varchar
        ,t.$1:Age::numeric(38,2)
        ,t.$1:Fare::numeric(38,2)
        ,t.$1:Pclass::int
        ,t.$1:Survived::int
        ,CASE 
            WHEN t.$1:Age::numeric(38,2) < 18 THEN 'Child'
            WHEN t.$1:Age::numeric(38,2) < 65 THEN 'Adult'
            ELSE 'Senior'
         END
        ,CASE 
            WHEN t.$1:Fare::numeric(38,2) < 10 THEN 'Low'
            WHEN t.$1:Fare::numeric(38,2) < 50 THEN 'Medium'
            ELSE 'High'
         END
        ,METADATA$FILENAME
        ,METADATA$FILE_ROW_NUMBER
    FROM @s3_stage/etl_testing/copy_into_snowpipe/ AS t
)
PATTERN = '.*\.parquet$'
FILE_FORMAT = (FORMAT_NAME= 'my_parquet_file_format');

SELECT COUNT(*) AS rows_loaded FROM titanic_4_transformed;

SELECT *
FROM titanic_4_transformed
LIMIT 20;


/***********************************************************************
  Cleanup
************************************************************************/
DROP STAGE IF EXISTS s3_stage;
DROP FILE FORMAT IF EXISTS my_parquet_file_format;
DROP TABLE IF EXISTS titanic_1; 
DROP TABLE IF EXISTS titanic_2;
DROP PIPE IF EXISTS pipe_demo;
DROP DYNAMIC TABLE IF EXISTS my_table;
DROP TABLE IF EXISTS titanic_3;
DROP TASK IF EXISTS load_my_data; 
DROP TABLE IF EXISTS titanic_4;
DROP TABLE IF EXISTS titanic_4_transformed;
*
퉝� dc3cfc138c34600b461b8520798a49be
��
0setup_no/transformations/merge_streams_tasks.sql��/***************************************************************************************************
 MERGE DEMO: The "Hard Way" (Without Dynamic Tables)
 
 This script replicates the EXACT same pipeline as the Dynamic Tables demo,
 but uses MERGE + Streams + Tasks instead.
 
 Dynamic Tables version:  4 CREATE DYNAMIC TABLE statements (~40 lines of transformation SQL)
 This version:            4 tables + 6 streams + 5 tasks + 4 stored procedures (~300 lines)
 
 Same data. Same transformations. Same result. Cumulative aggregates are built twice
 (CUMULATIVE_PURCHASES vs CUMULATIVE_PURCHASES_MERGE) so you can compare DELETE+INSERT vs MERGE.

 ┌─────────────────────────────────────────────────────────────────────────────────┐
 │                         COMPLEXITY COMPARISON                                  │
 ├──────────────────────────────┬────────────────────┬────────────────────────────┤
 │ Aspect                       │ Dynamic Tables     │ MERGE Pipeline             │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Objects to manage            │ 4 DTs              │ 5 target tables (incl.   │
 │                              │                    │ side-by-side cumulatives)+ │
 │                              │                    │ 6 streams + 5 tasks +      │
 │                              │                    │ 4 procedures ≈ 20 objects  │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Lines of DDL/DML             │ ~40                │ ~300+                      │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Dependency management        │ Automatic          │ Manual task DAG            │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Change detection             │ Built-in           │ Must create streams        │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Incremental logic            │ Automatic          │ Must write MERGE logic     │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Initial backfill             │ ON_CREATE          │ Manual INSERT...SELECT     │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Schema evolution             │ ALTER DT           │ ALTER every downstream     │
 │                              │                    │ table + procedure + MERGE  │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Monitoring                   │ REFRESH_HISTORY    │ Must build custom logging  │
 ├──────────────────────────────┼────────────────────┼────────────────────────────┤
 │ Error handling               │ Built-in retry     │ Must handle per procedure  │
 └──────────────────────────────┴────────────────────┴────────────────────────────┘
****************************************************************************************************/

/******************************************************************************************
 SECTION 0: Pre-Demo Cleanup
*******************************************************************************************/
CREATE DATABASE IF NOT EXISTS DEMO;
CREATE SCHEMA IF NOT EXISTS DEMO.DT_DEMO_MERGE_ALT;
USE DATABASE DEMO;
USE SCHEMA DEMO.DT_DEMO_MERGE_ALT;
USE WAREHOUSE WH_XS;

-- Drop tasks first (must suspend root first, then children)
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.ROOT_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_TASK SUSPEND;

DROP TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_TASK;
DROP TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_TASK;
DROP TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_TASK;
DROP TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_TASK;
DROP TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.ROOT_TASK;

DROP PROCEDURE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_SP();
DROP PROCEDURE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_SP();
DROP PROCEDURE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_SP();
DROP PROCEDURE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_SP();

DROP STREAM IF EXISTS DEMO.DT_DEMO_MERGE_ALT.STR_CUSTOMERS;
DROP STREAM IF EXISTS DEMO.DT_DEMO_MERGE_ALT.STR_ORDERS;
DROP STREAM IF EXISTS DEMO.DT_DEMO_MERGE_ALT.STR_PRODUCT_INVENTORY;
DROP STREAM IF EXISTS DEMO.DT_DEMO_MERGE_ALT.STR_CUSTOMER_ORDERS;
DROP STREAM IF EXISTS DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_CUMULATIVE;
DROP STREAM IF EXISTS DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_ALERT;

DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.PRODUCT_INVENTORY_ALERT;
DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE;
DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES;
DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT;
DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS;



/******************************************************************************************
 SECTION 1: Shared Base Tables (in DT_DEMO)
 
 Both pipelines read from the SAME base tables. When you insert new data,
 it flows through the Dynamic Tables automatically AND through the
 MERGE + Streams + Tasks pipeline — side by side.
*******************************************************************************************/
CREATE SCHEMA IF NOT EXISTS DEMO.DT_DEMO;

CREATE TRANSIENT TABLE IF NOT EXISTS DEMO.DT_DEMO.CUSTOMERS AS
SELECT * FROM TABLE(DEMO.DT_DEMO.generate_customer_data(1000)) ORDER BY 1;

CREATE TRANSIENT TABLE IF NOT EXISTS DEMO.DT_DEMO.PRODUCT_INVENTORY AS
SELECT * FROM TABLE(DEMO.DT_DEMO.generate_product_inventory_data(30)) ORDER BY 1;

CREATE TRANSIENT TABLE IF NOT EXISTS DEMO.DT_DEMO.ORDERS AS
SELECT * FROM TABLE(DEMO.DT_DEMO.generate_sales_data(5000));


/******************************************************************************************
 SECTION 2: Target Tables 
 
 With Dynamic Tables, you just write the SELECT and the table is created for you.
 Here we have to manually define every column and type.
*******************************************************************************************/

-- Target 1: CUSTOMER_ORDERS (equivalent to DT customer_orders)
CREATE OR REPLACE TABLE DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS (
    ORDER_ID        NUMBER(38,0),
    CUSTOMER_ID     NUMBER(10,0),
    CUSTOMER_NAME   VARCHAR(100),
    REGION          VARCHAR(50),
    PRODUCT_ID      NUMBER(38,0),
    QUANTITY        NUMBER(38,0),
    ORDER_TOTAL     NUMBER(10,2),
    PURCHASE_DATE   DATE
);

-- Target 2: SALES_REPORT (equivalent to DT sales_report)
CREATE OR REPLACE TABLE DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT (
    CUSTOMER_ID              NUMBER(10,0),
    CUSTOMER_NAME            VARCHAR(100),
    ORDER_ID                 NUMBER(38,0),
    PRODUCT_ID               NUMBER(38,0),
    PRODUCT_NAME             VARCHAR(100),
    ORDER_TOTAL              NUMBER(10,2),
    QUANTITY                 NUMBER(38,0),
    UNITSALESPRICE           NUMBER(16,8),
    PURCHASE_DATE            DATE,
    DAYS_SINCE_LAST_PURCHASE NUMBER(9,0),
    CUSTOMER_SK              VARCHAR
);

-- Target 3a: CUMULATIVE_PURCHASES — DELETE + INSERT for touched customers
--             (same as before; kept as the default name for compatibility)
CREATE OR REPLACE TABLE DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES (
    CUSTOMER_ID      NUMBER(10,0),
    CUSTOMER_NAME    VARCHAR(100),
    TOTAL_SALES      NUMBER(22,2),
    TOTAL_ORDERS     NUMBER(18,0),
    DISTINCT_PRODUCTS NUMBER(18,0)
);

-- Target 3b: Same grain + metrics, maintained with MERGE (+ NOT MATCHED BY SOURCE DELETE)
--             Built in the same proc so the stream is consumed once; compare with 3a in demos.
CREATE OR REPLACE TABLE DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE (
    CUSTOMER_ID       NUMBER(10,0),
    CUSTOMER_NAME     VARCHAR(100),
    TOTAL_SALES       NUMBER(22,2),
    TOTAL_ORDERS      NUMBER(18,0),
    DISTINCT_PRODUCTS NUMBER(18,0)
);

-- Target 4: PRODUCT_INVENTORY_ALERT (equivalent to DT product_inventory_alert)
CREATE OR REPLACE TABLE DEMO.DT_DEMO_MERGE_ALT.PRODUCT_INVENTORY_ALERT (
    PRODUCT_ID       NUMBER(38,0),
    PRODUCT_NAME     VARCHAR(100),
    LATEST_SALES_DATE DATE,
    BEGINING_STOCK   NUMBER(10,2),
    TOTALUNITSOLD    NUMBER(38,0),
    UNITSLEFT        NUMBER(38,2),
    PERCENT_UNITLEFT NUMBER(38,2),
    ROWCREATIONTIME  TIMESTAMP_LTZ(9)
);


/******************************************************************************************
 SECTION 3: Streams (6 total)
 
 With Dynamic Tables, change detection is automatic. Here we must create
 and manage a stream for every source table, PLUS intermediate tables.
 
 We also need TWO streams on SALES_REPORT because a stream can only be 
 consumed once per DML transaction, and two downstream targets need it.
*******************************************************************************************/

-- Streams on shared base tables (in DT_DEMO)
CREATE OR REPLACE STREAM DEMO.DT_DEMO_MERGE_ALT.STR_CUSTOMERS
    ON TABLE DEMO.DT_DEMO.CUSTOMERS
    APPEND_ONLY = TRUE;

CREATE OR REPLACE STREAM DEMO.DT_DEMO_MERGE_ALT.STR_ORDERS
    ON TABLE DEMO.DT_DEMO.ORDERS
    APPEND_ONLY = TRUE;

CREATE OR REPLACE STREAM DEMO.DT_DEMO_MERGE_ALT.STR_PRODUCT_INVENTORY
    ON TABLE DEMO.DT_DEMO.PRODUCT_INVENTORY;

-- Stream on intermediate target (CUSTOMER_ORDERS feeds SALES_REPORT)
CREATE OR REPLACE STREAM DEMO.DT_DEMO_MERGE_ALT.STR_CUSTOMER_ORDERS
    ON TABLE DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS
    APPEND_ONLY = TRUE;

-- TWO streams on SALES_REPORT (one per downstream consumer)
CREATE OR REPLACE STREAM DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_CUMULATIVE
    ON TABLE DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
    APPEND_ONLY = TRUE;

CREATE OR REPLACE STREAM DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_ALERT
    ON TABLE DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
    APPEND_ONLY = TRUE;


/******************************************************************************************
 SECTION 4: Stored Procedures (4 total)
 
 Each procedure contains the MERGE logic that replicates one Dynamic Table.
 With DTs, you write a SELECT. Here you write a full MERGE with match keys,
 update/insert clauses, and handle recomputation of window functions.
*******************************************************************************************/

-- PROCEDURE 1: MERGE_CUSTOMER_ORDERS_SP
-- Equivalent to: CREATE DYNAMIC TABLE customer_orders ... 
--                SELECT ... FROM customers JOIN orders ...
CREATE OR REPLACE PROCEDURE DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_SP()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    MERGE INTO DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS AS tgt
    USING (
        SELECT
            s.SALES_DATA:order_id::NUMBER AS ORDER_ID,
            c.CUST_ID AS CUSTOMER_ID,
            c.CUSTOMER_NAME,
            c.REGION,
            s.SALES_DATA:purchase.product_id::NUMBER AS PRODUCT_ID,
            s.SALES_DATA:purchase.quantity::NUMBER AS QUANTITY,
            s.SALES_DATA:purchase.order_total::NUMBER(10,2) AS ORDER_TOTAL,
            s.SALES_DATA:purchase.purchase_date::DATE AS PURCHASE_DATE
        FROM DEMO.DT_DEMO.CUSTOMERS AS c
        JOIN DEMO.DT_DEMO_MERGE_ALT.STR_ORDERS AS s
            ON c.CUST_ID = s.SALES_DATA:custid::NUMBER
    ) AS src
    ON tgt.ORDER_ID = src.ORDER_ID
    WHEN MATCHED THEN UPDATE SET
        tgt.CUSTOMER_ID   = src.CUSTOMER_ID,
        tgt.CUSTOMER_NAME = src.CUSTOMER_NAME,
        tgt.REGION        = src.REGION,
        tgt.PRODUCT_ID    = src.PRODUCT_ID,
        tgt.QUANTITY       = src.QUANTITY,
        tgt.ORDER_TOTAL    = src.ORDER_TOTAL,
        tgt.PURCHASE_DATE  = src.PURCHASE_DATE
    WHEN NOT MATCHED THEN INSERT (
        ORDER_ID, CUSTOMER_ID, CUSTOMER_NAME, REGION, PRODUCT_ID, QUANTITY, ORDER_TOTAL, PURCHASE_DATE
    ) VALUES (
        src.ORDER_ID, src.CUSTOMER_ID, src.CUSTOMER_NAME, src.REGION, src.PRODUCT_ID,
        src.QUANTITY, src.ORDER_TOTAL, src.PURCHASE_DATE
    );
    RETURN 'MERGE_CUSTOMER_ORDERS completed';
END;
$$;


-- PROCEDURE 2: MERGE_SALES_REPORT_SP
-- Equivalent to: CREATE DYNAMIC TABLE sales_report ...
--                SELECT ... FROM customer_orders JOIN product_inventory ...
-- NOTE: DAYS_SINCE_LAST_PURCHASE uses a window function (LAG), so we must
-- recompute it for ALL rows of affected customers, not just new rows.
CREATE OR REPLACE PROCEDURE DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_SP()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    -- Step 1: Identify affected customers from new CUSTOMER_ORDERS rows
    CREATE OR REPLACE TEMPORARY TABLE DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUSTOMERS AS
    SELECT DISTINCT CUSTOMER_ID
    FROM DEMO.DT_DEMO_MERGE_ALT.STR_CUSTOMER_ORDERS;

    -- Step 2: Delete existing rows for affected customers (window function must be recomputed)
    DELETE FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
    WHERE CUSTOMER_ID IN (SELECT CUSTOMER_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUSTOMERS);

    -- Step 3: Re-insert fully recomputed rows for affected customers
    INSERT INTO DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
    SELECT
        t1.CUSTOMER_ID,
        t1.CUSTOMER_NAME,
        t1.ORDER_ID,
        t1.PRODUCT_ID,
        p.PRODUCT_NAME,
        t1.ORDER_TOTAL,
        t1.QUANTITY,
        (t1.ORDER_TOTAL / t1.QUANTITY) AS UNITSALESPRICE,
        t1.PURCHASE_DATE,
        DATEDIFF(DAY,
            LAG(t1.PURCHASE_DATE) OVER (PARTITION BY t1.CUSTOMER_ID ORDER BY t1.PURCHASE_DATE ASC, t1.ORDER_ID ASC),
            t1.PURCHASE_DATE
        ) AS DAYS_SINCE_LAST_PURCHASE,
        t1.CUSTOMER_ID || '-' || t1.PRODUCT_ID || '-' || t1.PURCHASE_DATE AS CUSTOMER_SK
    FROM DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS AS t1
    INNER JOIN DEMO.DT_DEMO.PRODUCT_INVENTORY AS p
        ON t1.PRODUCT_ID = p.PRODUCT_ID
    WHERE t1.CUSTOMER_ID IN (SELECT CUSTOMER_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUSTOMERS);

    DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUSTOMERS;
    RETURN 'MERGE_SALES_REPORT completed';
END;
$$;


-- PROCEDURE 3: MERGE_CUMULATIVE_PURCHASES_SP
-- Equivalent to: CREATE DYNAMIC TABLE cumulative_purchases ...
--                SELECT ... GROUP BY customer_id, customer_name
--
-- Side-by-side: (A) DELETE + rows for touched customers then INSERT fresh aggregates
--               (B) MERGE recomputed aggregates + delete target rows that no longer qualify
-- One read from STR_SALES_REPORT_CUMULATIVE (consumes the stream); both paths use the same id set.
CREATE OR REPLACE PROCEDURE DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_SP()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    CREATE OR REPLACE TEMPORARY TABLE DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUST_AGG AS
    SELECT DISTINCT CUSTOMER_ID
    FROM DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_CUMULATIVE;

    -- (A) DELETE + INSERT into CUMULATIVE_PURCHASES
    DELETE FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
    WHERE CUSTOMER_ID IN (SELECT CUSTOMER_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUST_AGG);

    INSERT INTO DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
    SELECT
        a.CUSTOMER_ID,
        a.CUSTOMER_NAME,
        SUM(a.ORDER_TOTAL)           AS TOTAL_SALES,
        COUNT(a.CUSTOMER_SK)         AS TOTAL_ORDERS,
        COUNT(DISTINCT a.PRODUCT_ID) AS DISTINCT_PRODUCTS
    FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT AS a
    WHERE a.PURCHASE_DATE >= DATEADD('MM', -6, GETDATE())
      AND a.CUSTOMER_ID IN (SELECT CUSTOMER_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUST_AGG)
    GROUP BY
        a.CUSTOMER_ID,
        a.CUSTOMER_NAME;

    -- (B) MERGE into CUMULATIVE_PURCHASES_MERGE (same source query as the INSERT above)
    MERGE INTO DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE AS tgt
    USING (
        SELECT
            a.CUSTOMER_ID,
            a.CUSTOMER_NAME,
            SUM(a.ORDER_TOTAL)           AS TOTAL_SALES,
            COUNT(a.CUSTOMER_SK)         AS TOTAL_ORDERS,
            COUNT(DISTINCT a.PRODUCT_ID) AS DISTINCT_PRODUCTS
        FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT AS a
        WHERE a.PURCHASE_DATE >= DATEADD('MM', -6, GETDATE())
          AND a.CUSTOMER_ID IN (SELECT CUSTOMER_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUST_AGG)
        GROUP BY
            a.CUSTOMER_ID,
            a.CUSTOMER_NAME
    ) AS src
    ON tgt.CUSTOMER_ID = src.CUSTOMER_ID
    WHEN MATCHED THEN UPDATE SET
        tgt.CUSTOMER_NAME      = src.CUSTOMER_NAME,
        tgt.TOTAL_SALES        = src.TOTAL_SALES,
        tgt.TOTAL_ORDERS       = src.TOTAL_ORDERS,
        tgt.DISTINCT_PRODUCTS  = src.DISTINCT_PRODUCTS
    WHEN NOT MATCHED THEN INSERT (
        CUSTOMER_ID, CUSTOMER_NAME, TOTAL_SALES, TOTAL_ORDERS, DISTINCT_PRODUCTS
    ) VALUES (
        src.CUSTOMER_ID, src.CUSTOMER_NAME, src.TOTAL_SALES, src.TOTAL_ORDERS, src.DISTINCT_PRODUCTS
    );

    -- Delete affected customers that no longer qualify (aged out of the 6-month window)
    DELETE FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE
    WHERE CUSTOMER_ID IN (SELECT CUSTOMER_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUST_AGG)
      AND CUSTOMER_ID NOT IN (
          SELECT CUSTOMER_ID FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
          WHERE PURCHASE_DATE >= DATEADD('MM', -6, GETDATE())
      );

    DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_CUST_AGG;
    RETURN 'MERGE_CUMULATIVE_PURCHASES completed (DELETE+INSERT + MERGE tables)';
END;
$$;


-- PROCEDURE 4: MERGE_PRODUCT_INVENTORY_ALERT_SP
-- Equivalent to: CREATE DYNAMIC TABLE product_inventory_alert ...
--                SELECT ... QUALIFY ROW_NUMBER() OVER (...) = 1
-- Window function + QUALIFY requires full recompute per affected product.
CREATE OR REPLACE PROCEDURE DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_SP()
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    -- Identify products with changed sales data
    CREATE OR REPLACE TEMPORARY TABLE DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_PRODUCTS AS
    SELECT DISTINCT PRODUCT_ID
    FROM DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_ALERT;

    -- Delete + re-insert for affected products
    DELETE FROM DEMO.DT_DEMO_MERGE_ALT.PRODUCT_INVENTORY_ALERT
    WHERE PRODUCT_ID IN (SELECT PRODUCT_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_PRODUCTS);

    INSERT INTO DEMO.DT_DEMO_MERGE_ALT.PRODUCT_INVENTORY_ALERT
    SELECT
        S.PRODUCT_ID,
        S.PRODUCT_NAME,
        S.PURCHASE_DATE AS LATEST_SALES_DATE,
        P.STOCK AS BEGINING_STOCK,
        SUM(S.QUANTITY) OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE) AS TOTALUNITSOLD,
        (P.STOCK - TOTALUNITSOLD) AS UNITSLEFT,
        ROUND(((P.STOCK - TOTALUNITSOLD) / P.STOCK) * 100, 2) AS PERCENT_UNITLEFT,
        CURRENT_TIMESTAMP() AS ROWCREATIONTIME
    FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT AS S
    JOIN DEMO.DT_DEMO.PRODUCT_INVENTORY AS P
        ON S.PRODUCT_ID = P.PRODUCT_ID
    WHERE S.PRODUCT_ID IN (SELECT PRODUCT_ID FROM DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_PRODUCTS)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE DESC) = 1;

    DROP TABLE IF EXISTS DEMO.DT_DEMO_MERGE_ALT._TMP_AFFECTED_PRODUCTS;
    RETURN 'MERGE_PRODUCT_INVENTORY_ALERT completed';
END;
$$;


/******************************************************************************************
 SECTION 5: Task DAG (5 tasks)
 
 With Dynamic Tables, dependencies are handled automatically via DOWNSTREAM lag.
 Here we must manually wire a task tree with AFTER clauses and stream checks.
 
 ROOT_TASK (1 min) 
     └──> MERGE_CUSTOMER_ORDERS_TASK
              └──> MERGE_SALES_REPORT_TASK
                       ├──> MERGE_CUMULATIVE_PURCHASES_TASK
                       └──> MERGE_PRODUCT_INVENTORY_ALERT_TASK
*******************************************************************************************/

-- Root task: scheduler entry point (does nothing itself)
CREATE OR REPLACE TASK DEMO.DT_DEMO_MERGE_ALT.ROOT_TASK
    WAREHOUSE = WH_XS
    SCHEDULE = '1 MINUTE'
AS
    SELECT 1;

-- Layer 1: Combine customers + orders
CREATE OR REPLACE TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_TASK
    WAREHOUSE = WH_XS
    AFTER DEMO.DT_DEMO_MERGE_ALT.ROOT_TASK
    WHEN SYSTEM$STREAM_HAS_DATA('DEMO.DT_DEMO_MERGE_ALT.STR_ORDERS')
AS
    CALL DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_SP();

-- Layer 2: Add product info + calculations
CREATE OR REPLACE TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_TASK
    WAREHOUSE = WH_XS
    AFTER DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_TASK
    WHEN SYSTEM$STREAM_HAS_DATA('DEMO.DT_DEMO_MERGE_ALT.STR_CUSTOMER_ORDERS')
AS
    CALL DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_SP();

-- Layer 3a: Aggregate by customer
CREATE OR REPLACE TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_TASK
    WAREHOUSE = WH_XS
    AFTER DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_TASK
    WHEN SYSTEM$STREAM_HAS_DATA('DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_CUMULATIVE')
AS
    CALL DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_SP();

-- Layer 3b: Product inventory alerts
CREATE OR REPLACE TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_TASK
    WAREHOUSE = WH_XS
    AFTER DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_TASK
    WHEN SYSTEM$STREAM_HAS_DATA('DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_ALERT')
AS
    CALL DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_SP();


/******************************************************************************************
 SECTION 6: Initial Data Backfill
 
 With Dynamic Tables, data is populated automatically via INITIALIZE = ON_CREATE.
 Here we must manually write INSERT...SELECT for each table in dependency order.
 
 We can't use the stored procedures here because streams were created AFTER the
 base table CTAS statements, so they have no data to consume. Another gotcha
 you don't have to think about with Dynamic Tables.
*******************************************************************************************/

-- Backfill 1: CUSTOMER_ORDERS (same transformation as the DT)
INSERT INTO DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS
SELECT
    s.SALES_DATA:order_id::NUMBER AS ORDER_ID,
    c.CUST_ID AS CUSTOMER_ID,
    c.CUSTOMER_NAME,
    c.REGION,
    s.SALES_DATA:purchase.product_id::NUMBER AS PRODUCT_ID,
    s.SALES_DATA:purchase.quantity::NUMBER AS QUANTITY,
    s.SALES_DATA:purchase.order_total::NUMBER(10,2) AS ORDER_TOTAL,
    s.SALES_DATA:purchase.purchase_date::DATE AS PURCHASE_DATE
FROM DEMO.DT_DEMO.CUSTOMERS AS c
JOIN DEMO.DT_DEMO.ORDERS AS s
    ON c.CUST_ID = s.SALES_DATA:custid::NUMBER;

-- Backfill 2: SALES_REPORT
INSERT INTO DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
SELECT
    t1.CUSTOMER_ID,
    t1.CUSTOMER_NAME,
    t1.ORDER_ID,
    t1.PRODUCT_ID,
    p.PRODUCT_NAME,
    t1.ORDER_TOTAL,
    t1.QUANTITY,
    (t1.ORDER_TOTAL / t1.QUANTITY) AS UNITSALESPRICE,
    t1.PURCHASE_DATE,
    DATEDIFF(DAY,
        LAG(t1.PURCHASE_DATE) OVER (PARTITION BY t1.CUSTOMER_ID ORDER BY t1.PURCHASE_DATE ASC, t1.ORDER_ID ASC),
        t1.PURCHASE_DATE
    ) AS DAYS_SINCE_LAST_PURCHASE,
    t1.CUSTOMER_ID || '-' || t1.PRODUCT_ID || '-' || t1.PURCHASE_DATE AS CUSTOMER_SK
FROM DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS AS t1
INNER JOIN DEMO.DT_DEMO.PRODUCT_INVENTORY AS p
    ON t1.PRODUCT_ID = p.PRODUCT_ID;

-- Backfill 3: CUMULATIVE_PURCHASES (both tables — same query)
INSERT INTO DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
SELECT
    a.CUSTOMER_ID,
    a.CUSTOMER_NAME,
    SUM(a.ORDER_TOTAL) AS TOTAL_SALES,
    COUNT(a.CUSTOMER_SK) AS TOTAL_ORDERS,
    COUNT(DISTINCT a.PRODUCT_ID) AS DISTINCT_PRODUCTS
FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT AS a
WHERE a.PURCHASE_DATE >= DATEADD('MM', -6, GETDATE())
GROUP BY a.CUSTOMER_ID, a.CUSTOMER_NAME;

INSERT INTO DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE
SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES;

-- Backfill 4: PRODUCT_INVENTORY_ALERT
INSERT INTO DEMO.DT_DEMO_MERGE_ALT.PRODUCT_INVENTORY_ALERT
SELECT
    S.PRODUCT_ID,
    S.PRODUCT_NAME,
    S.PURCHASE_DATE AS LATEST_SALES_DATE,
    P.STOCK AS BEGINING_STOCK,
    SUM(S.QUANTITY) OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE) AS TOTALUNITSOLD,
    (P.STOCK - TOTALUNITSOLD) AS UNITSLEFT,
    ROUND(((P.STOCK - TOTALUNITSOLD) / P.STOCK) * 100, 2) AS PERCENT_UNITLEFT,
    CURRENT_TIMESTAMP() AS ROWCREATIONTIME
FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT AS S
JOIN DEMO.DT_DEMO.PRODUCT_INVENTORY AS P
    ON S.PRODUCT_ID = P.PRODUCT_ID
QUALIFY ROW_NUMBER() OVER (PARTITION BY S.PRODUCT_ID ORDER BY S.PURCHASE_DATE DESC) = 1;

-- Advance intermediate streams past the backfill data so they don't re-process it
-- (Yet another thing you don't need to worry about with Dynamic Tables)
CREATE OR REPLACE TEMPORARY TABLE DEMO.DT_DEMO_MERGE_ALT._TMP_ADVANCE1 AS
    SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.STR_CUSTOMER_ORDERS;
CREATE OR REPLACE TEMPORARY TABLE DEMO.DT_DEMO_MERGE_ALT._TMP_ADVANCE2 AS
    SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_CUMULATIVE;
CREATE OR REPLACE TEMPORARY TABLE DEMO.DT_DEMO_MERGE_ALT._TMP_ADVANCE3 AS
    SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.STR_SALES_REPORT_ALERT;

-- Verify initial data
SELECT 'CUSTOMER_ORDERS' AS TABLE_NAME, COUNT(*) AS ROW_COUNT FROM DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS
UNION ALL
SELECT 'SALES_REPORT', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
UNION ALL
SELECT 'CUMULATIVE_PURCHASES (DELETE+INSERT)', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
UNION ALL
SELECT 'CUMULATIVE_PURCHASES_MERGE (MERGE)', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE
UNION ALL
SELECT 'PRODUCT_INVENTORY_ALERT', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.PRODUCT_INVENTORY_ALERT;

-- Side-by-side: row counts should match; EXCEPT should return no rows when both paths agree
SELECT
    'DELETE+INSERT' AS AGG_PATTERN,
    COUNT(*)        AS ROW_CNT
FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
UNION ALL
SELECT 'MERGE', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE;

SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
MINUS
SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE;


/******************************************************************************************
 SECTION 7: Resume Tasks (start the pipeline)
 
 Tasks must be resumed in reverse dependency order (leaf tasks first, root last).
 With Dynamic Tables, you just CREATE and they start automatically.
*******************************************************************************************/
ALTER TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_TASK RESUME;
ALTER TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_TASK RESUME;
ALTER TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_TASK RESUME;
ALTER TASK DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_TASK RESUME;
ALTER TASK DEMO.DT_DEMO_MERGE_ALT.ROOT_TASK RESUME;


/******************************************************************************************
 SECTION 8: Demo - Add New Data (triggers the pipeline)
 
 Same function calls as the DT demo. Insert new sales data and watch it propagate.
*******************************************************************************************/
INSERT INTO DEMO.DT_DEMO.ORDERS
    SELECT * FROM TABLE(DEMO.DT_DEMO.generate_sales_data(2000));

-- Check raw base table (shared — feeds both DTs and MERGE pipeline)
SELECT COUNT(*) FROM DEMO.DT_DEMO.ORDERS;

-- After ~1 minute, check target tables for updated counts
SELECT 'CUSTOMER_ORDERS' AS TABLE_NAME, COUNT(*) AS ROW_COUNT FROM DEMO.DT_DEMO_MERGE_ALT.CUSTOMER_ORDERS
UNION ALL
SELECT 'SALES_REPORT', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.SALES_REPORT
UNION ALL
SELECT 'CUMULATIVE_PURCHASES (DELETE+INSERT)', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
UNION ALL
SELECT 'CUMULATIVE_PURCHASES_MERGE (MERGE)', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE
UNION ALL
SELECT 'PRODUCT_INVENTORY_ALERT', COUNT(*) FROM DEMO.DT_DEMO_MERGE_ALT.PRODUCT_INVENTORY_ALERT;

-- Re-check parity after incremental load (expect 0 rows from each MINUS when tasks have run)
SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES
MINUS
SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE;
SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES_MERGE
MINUS
SELECT * FROM DEMO.DT_DEMO_MERGE_ALT.CUMULATIVE_PURCHASES;


/******************************************************************************************
 SECTION 9: Cleanup - Suspend tasks (leave objects for demo purposes)
*******************************************************************************************/
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.ROOT_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUSTOMER_ORDERS_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_SALES_REPORT_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_CUMULATIVE_PURCHASES_TASK SUSPEND;
ALTER TASK IF EXISTS DEMO.DT_DEMO_MERGE_ALT.MERGE_PRODUCT_INVENTORY_ALERT_TASK SUSPEND;

-- Full teardown (uncomment to drop everything)
-- DROP SCHEMA IF EXISTS DEMO.DT_DEMO_MERGE_ALT CASCADE;
*
�Ǫ� 4ac917f9c28bf20ace24bcfa2d41ebbe
�
Bsetup_no/transformations/dynamic_tables/generate_customer_data.sql�/****************************************************************************************************************
 FUNCTIONS FOR GENERATING DATA BELOW. ALSO IN QUICKSTART
 https://quickstarts.snowflake.com/guide/getting_started_with_dynamic_tables/index.html?index=..%2F..index#1
******************************************************************************************************************/

CREATE DATABASE IF NOT EXISTS DEMO;
CREATE SCHEMA IF NOT EXISTS DEMO.DT_DEMO;
USE DATABASE DEMO;
USE SCHEMA DEMO.DT_DEMO;

--FUNCTION 1

CREATE OR REPLACE FUNCTION generate_customer_data(num_records NUMBER)
RETURNS TABLE (
    cust_id NUMBER(10), 
    customer_name VARCHAR(100), 
    tier VARCHAR(20), 
    industry VARCHAR(50),
    region VARCHAR(50)
)
LANGUAGE PYTHON
RUNTIME_VERSION=3.12
HANDLER='CustTab'
PACKAGES = ('Faker')
AS $$
from faker import Faker
import random

fake = Faker()
tier_options = ['Basic', 'Gold', 'Premium']
industry_options = ['Retail', 'Technology', 'Healthcare', 'Finance', 'Manufacturing']
region_options = ['North America', 'Europe', 'Asia', 'South America', 'Australia']

class CustTab:
    def process(self, num_records):
        customer_id = 1000  # Starting customer ID                 
        for _ in range(num_records):
            cust_id = customer_id + 1
            customer_name = fake.company()  # Generate a fake business name
            tier = random.choice(tier_options)  # Randomly assign a tier
            industry = random.choice(industry_options)  # Random industry
            region = random.choice(region_options)  # Random region
            customer_id += 1
            yield (cust_id, customer_name, tier, industry, region)

$$;*
���� 185bfe778c17bb550a41423fe7b50d93
�
Asetup_no/transformations/dynamic_tables/generate_product_data.sql�/****************************************************************************************************************
 FUNCTIONS FOR GENERATING DATA BELOW. ALSO IN QUICKSTART
 https://quickstarts.snowflake.com/guide/getting_started_with_dynamic_tables/index.html?index=..%2F..index#1
******************************************************************************************************************/

CREATE DATABASE IF NOT EXISTS DEMO;
CREATE SCHEMA IF NOT EXISTS DEMO.DT_DEMO;
USE DATABASE DEMO;
USE SCHEMA DEMO.DT_DEMO;

--FUNCTION 2
create or replace function generate_product_inventory_data(num_records number)
returns table (
    product_id number(10), 
    product_name varchar(100), 
    stock number(10,2), 
    stockdate date
)
language python
runtime_version=3.12
handler='ProdTab'
packages = ('Faker')
as $$
from faker import Faker
import random
from datetime import datetime, timedelta
fake = Faker()

class ProdTab:
    # Generate multiple product records
    def process(self, num_records):
        product_id = 100 # Starting customer ID                 
        for _ in range(num_records):
            pid = product_id + 1
            pname = fake.catch_phrase()
            stock = round(random.uniform(500, 1000),0)
            # Get the current date
            current_date = datetime.now()
            
            # Calculate the maximum date (3 months from now)
            min_date = current_date - timedelta(days=90)
            
            # Generate a random date within the date range
            stockdate = fake.date_between_dates(min_date,current_date)

            product_id += 1
            yield (pid,pname,stock,stockdate)

$$;
*
���� 7d1b6ef72cb1493f71cb172372448d6f
�
?setup_no/transformations/dynamic_tables/generate_sales_data.sql�/****************************************************************************************************************
 FUNCTIONS FOR GENERATING DATA BELOW. ALSO IN QUICKSTART
 https://quickstarts.snowflake.com/guide/getting_started_with_dynamic_tables/index.html?index=..%2F..index#1
******************************************************************************************************************/

CREATE DATABASE IF NOT EXISTS DEMO;
CREATE SCHEMA IF NOT EXISTS DEMO.DT_DEMO;
USE DATABASE DEMO;
USE SCHEMA DEMO.DT_DEMO;

--FUNCTION 3
create or replace function generate_sales_data(num_records number)
returns table (
    sales_data variant
)
language python
runtime_version=3.12
handler='genCustPurchase'
packages = ('Faker')
as $$
from faker import Faker
import random
from datetime import datetime, timedelta

fake = Faker()

class genCustPurchase:
    # Generate multiple customer purchase records
    def process(self, num_records):       
        # Create base timestamp in milliseconds for unique order IDs
        base_timestamp = int(datetime.now().timestamp() * 1000)
        order_counter = 0
        for _ in range(num_records):
            c_id = fake.random_int(min=1001, max=1999)
            order_id = base_timestamp + order_counter
            
            # Get the current date
            current_date = datetime.now()
            
            # Calculate the maximum date (2 days back from now)
            min_date = current_date - timedelta(days=2)
            
            # Generate a random date within the date range
            pdate = fake.date_between_dates(min_date,current_date)
            
            # Create comprehensive sales data JSON
            sales_record = {
                'order_id': order_id,
                'custid': c_id,
                'purchase': {
                    'product_id': fake.random_int(min=101, max=130),
                    'quantity': fake.random_int(min=1, max=4),
                    'order_total': float(round(random.uniform(50, 10000), 2)),
                    'purchase_date': pdate.isoformat()  # Convert date to string for JSON
                }
            }
            
            yield (sales_record,)
            order_counter += 1

$$;
*
���� b3386bc52a411f6468d1706b06096036
�T
setup_no/RBAC_basics.sql�S/** OVERVIEW:

  Snowflake System Defined Role Definitions:
   1 - ORGADMIN: Role that manages operations at the organization level.
   2 - ACCOUNTADMIN: Role that encapsulates the SYSADMIN and SECURITYADMIN system-defined roles.
        It is the top-level role in the system and should be granted only to a limited/controlled number of users
        in your account.
   3 - SECURITYADMIN: Role that can manage any object grant globally, as well as create, monitor,
      and manage users and roles.
   4 - USERADMIN: Role that is dedicated to user and role management only.
   5 - SYSADMIN: Role that has privileges to create warehouses and databases in an account.
      If, as recommended, you create a role hierarchy that ultimately assigns all custom roles to the SYSADMIN role, this role also has
      the ability to grant privileges on warehouses, databases, and other objects to other roles.
   6 - PUBLIC: Pseudo-role that is automatically granted to every user and every role in your account. The PUBLIC role can own securable
      objects, just like any other role; however, the objects owned by the role are available to every other
      user and role in your account.

                            +---------------+
                            | ACCOUNTADMIN  |
                            +---------------+
                              ^    ^     ^
                              |    |     |
                +-------------+-+  |    ++-------------+
                | SECURITYADMIN |  |    |   SYSADMIN   |<------------+
                +---------------+  |    +--------------+             |
                        ^          |     ^        ^                  |
                        |          |     |        |                  |
                +-------+-------+  |     |  +-----+-------+  +-------+-----+
                |   USERADMIN   |  |     |  | CUSTOM ROLE |  | CUSTOM ROLE |
                +---------------+  |     |  +-------------+  +-------------+
                        ^          |     |      ^              ^      ^
                        |          |     |      |              |      |
                        |          |     |      |              |    +-+-----------+
                        |          |     |      |              |    | CUSTOM ROLE |
                        |          |     |      |              |    +-------------+
                        |          |     |      |              |           ^
                        |          |     |      |              |           |
                        +----------+-----+---+--+--------------+-----------+
                                             |
                                        +----+-----+
                                        |  PUBLIC  |
                                        +----------+
                                        
=============================================================
  SNOWFLAKE RBAC DEMO
  Demonstrates role-based access control with:
  - Role creation & hierarchy
  - Warehouse access control
  - Object creation privileges
  - Read-only grants & future grants
  - Privilege denial (INSERT fails for read-only role)

  Run this script sequentially in a Snowsight worksheet.

  https://docs.snowflake.com/en/user-guide/security-access-control-privileges#all-privileges-alphabetical
=============================================================
*/


/*=============================================================
  CLEANUP - REQUIRED - START FROM A CLEAN ENVIRONMENT
=============================================================*/
USE ROLE ACCOUNTADMIN;
DROP DATABASE IF EXISTS ENGINEERING_DB;
DROP WAREHOUSE IF EXISTS ENG_DEV_WH;
DROP WAREHOUSE IF EXISTS INTERN_WH;
DROP ROLE IF EXISTS ENGINEER_ROLE;
DROP ROLE IF EXISTS INTERN_ROLE;

-- =========================================================
-- STEP 1: ACCOUNTADMIN Creates Roles & Establishes Hierarchy
-- =========================================================
USE ROLE ACCOUNTADMIN;

USE SECONDARY ROLES NONE;

CREATE OR REPLACE ROLE ENGINEER_ROLE;
CREATE OR REPLACE ROLE INTERN_ROLE;

GRANT ROLE ENGINEER_ROLE TO ROLE ACCOUNTADMIN;
GRANT ROLE INTERN_ROLE TO ROLE ACCOUNTADMIN;

-- =========================================================
-- STEP 2: ACCOUNTADMIN Creates Warehouses
-- =========================================================
CREATE OR REPLACE WAREHOUSE ENG_DEV_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 30 --suspend after 30 second of inactivity.
    AUTO_RESUME = TRUE;

CREATE OR REPLACE WAREHOUSE INTERN_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 30 --suspend after 30 second of inactivity.
    AUTO_RESUME = TRUE;

CREATE OR REPLACE RESOURCE MONITOR INTERN_WH_MONITOR
    WITH CREDIT_QUOTA = 25
    FREQUENCY = WEEKLY
    START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 80 PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND;

ALTER WAREHOUSE INTERN_WH SET RESOURCE_MONITOR = INTERN_WH_MONITOR;

/*=========================================================
STEP 3: Grant Warehouse Privileges


 Snowflake Warehouse Privilege Grants:

https://docs.snowflake.com/en/user-guide/security-access-control-privileges#virtual-warehouse-privileges
 
  1 - MODIFY: Enables altering any properties of a warehouse, including changing its size.
  2 - MONITOR: Enables viewing current and past queries executed on a warehouse as well as usage
       statistics on that warehouse.
  3 - OPERATE: Enables changing the state of a warehouse (stop, start, suspend, resume). In addition,
       enables viewing current and past queries executed on a warehouse and aborting any executing queries.
  4 - USAGE: Enables using a virtual warehouse and, as a result, executing queries on the warehouse.
       If the warehouse is configured to auto-resume when a SQL statement is submitted to it, the warehouse
       resumes automatically and executes the statement.
  5 - ALL: Grants all privileges, except OWNERSHIP, on the warehouse.


   ENGINEER_ROLE  -> USAGE, OPERATE, MODIFY, MONITOR on ENG_DEV_WH
   ENGINEER_ROLE  -> ALL PRIVILEGES on INTERN_WH
   INTERN_ROLE    -> USAGE only on INTERN_WH
===========================================================*/

GRANT USAGE, OPERATE, MONITOR ON WAREHOUSE ENG_DEV_WH TO ROLE ENGINEER_ROLE;
GRANT ALL PRIVILEGES ON WAREHOUSE INTERN_WH TO ROLE ENGINEER_ROLE;

GRANT USAGE ON WAREHOUSE INTERN_WH TO ROLE INTERN_ROLE;

-- =========================================================
-- STEP 4: Grant Object Creation Privileges to ENGINEER_ROLE
-- =========================================================
GRANT CREATE DATABASE ON ACCOUNT TO ROLE ENGINEER_ROLE;
GRANT MANAGE GRANTS ON ACCOUNT TO ROLE ENGINEER_ROLE;

-- =========================================================
-- STEP 5: ENGINEER_ROLE Creates a Database, Table, and View
-- =========================================================
USE ROLE ENGINEER_ROLE;
USE WAREHOUSE ENG_DEV_WH;

CREATE OR REPLACE DATABASE ENGINEERING_DB;
CREATE OR REPLACE SCHEMA ENGINEERING_DB.ENG_SCHEMA;

CREATE OR REPLACE TABLE ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS (
    ID INT,
    PROJECT_NAME VARCHAR,
    STATUS VARCHAR,
    BUDGET NUMBER(12,2),
    LEAD_NAME VARCHAR
);

INSERT INTO ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS VALUES
    (1, 'Data Pipeline',   'Active',   150000, 'Alice'),
    (2, 'ML Platform',     'Active',   280000, 'Bob'),
    (3, 'Dashboard v2',    'Planning', 75000,  'Carol'),
    (4, 'API Gateway',     'Complete', 120000, 'Dave'),
    (5, 'Security Audit',  'Active',   95000,  'Eve');

CREATE OR REPLACE VIEW ENGINEERING_DB.ENG_SCHEMA.ACTIVE_COMPANY_PROJECTS AS
    SELECT 
         ID, 
         PROJECT_NAME,
         BUDGET,
         LEAD_NAME
    FROM 
        ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS
    WHERE 
        STATUS = 'Active';

-- Verify the data
SELECT * FROM ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS;
SELECT * FROM ENGINEERING_DB.ENG_SCHEMA.ACTIVE_COMPANY_PROJECTS;

-- =========================================================
-- STEP 6: INTERN_ROLE Cannot See Any Objects
--   Expected: Both queries FAIL with insufficient privileges
-- =========================================================
USE ROLE INTERN_ROLE;

USE WAREHOUSE ENG_DEV_WH; --Fails

USE WAREHOUSE INTERN_WH;

-- EXPECTED FAILURE: Object does not exist or not authorized
SELECT * FROM ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS;

-- EXPECTED FAILURE: Object does not exist or not authorized
SELECT * FROM ENGINEERING_DB.ENG_SCHEMA.ACTIVE_COMPANY_PROJECTS;

/* =========================================================
-- STEP 7: ENGINEER_ROLE Grants Read-Only Access to INTERN_ROLE
--   Includes FUTURE GRANTS for any new tables/views
https://docs.snowflake.com/en/user-guide/security-access-control-privileges#database-privileges
-- =========================================================*/
USE ROLE ENGINEER_ROLE;

GRANT USAGE ON DATABASE ENGINEERING_DB TO ROLE INTERN_ROLE;

GRANT USAGE ON SCHEMA ENGINEERING_DB.ENG_SCHEMA TO ROLE INTERN_ROLE;

GRANT SELECT ON TABLE ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS TO ROLE INTERN_ROLE;

GRANT SELECT ON VIEW ENGINEERING_DB.ENG_SCHEMA.ACTIVE_COMPANY_PROJECTS TO ROLE INTERN_ROLE;

-- Future grants: INTERN_ROLE automatically gets SELECT on any new tables/views in this schema
GRANT SELECT ON FUTURE TABLES IN SCHEMA ENGINEERING_DB.ENG_SCHEMA TO ROLE INTERN_ROLE;

GRANT SELECT ON FUTURE VIEWS IN SCHEMA ENGINEERING_DB.ENG_SCHEMA TO ROLE INTERN_ROLE;

-- =========================================================
-- STEP 8: INTERN_ROLE Can Now Read Data, But Cannot Write
-- =========================================================
USE ROLE INTERN_ROLE;
USE WAREHOUSE INTERN_WH;

-- SUCCESS: Intern can now read
SELECT * FROM ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS;
SELECT * FROM ENGINEERING_DB.ENG_SCHEMA.ACTIVE_COMPANY_PROJECTS;

-- EXPECTED FAILURE: Intern does NOT have INSERT privilege
INSERT INTO ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS VALUES (6, 'Intern Project A', 'Active', 0, 'Intern');

--Now use Engineering role to insert the data. 
USE ROLE ENGINEER_ROLE;

INSERT INTO ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS VALUES (6, 'Intern Project A', 'Active', 0, 'Intern');

--Intern can see that data that the engineering role just inserted. 
USE ROLE INTERN_ROLE;
SELECT * FROM ENGINEERING_DB.ENG_SCHEMA.COMPANY_PROJECTS;

/*
=============================================================
  CLEANUP (optional)
=============================================================
USE ROLE ACCOUNTADMIN;
DROP DATABASE IF EXISTS ENGINEERING_DB;
DROP WAREHOUSE IF EXISTS ENG_DEV_WH;
DROP WAREHOUSE IF EXISTS INTERN_WH;
DROP ROLE IF EXISTS ENGINEER_ROLE;
DROP ROLE IF EXISTS INTERN_ROLE;
*/
*
���� 8e5b9fdb109ef61ba80a66abf62cb076
�
setup_no/clones.sql�-- our Accountadmin role will be used for this demo. Really could be any role that has permissions to create a db + schema + table. 
USE ROLE accountadmin;

CREATE DATABASE IF NOT EXISTS DEMO_DB; 
USE DATABASE DEMO_DB; 
CREATE SCHEMA IF NOT EXISTS DEMO_SCHEMA;
USE SCHEMA DEMO_SCHEMA; 

-- Create the Customers table
CREATE OR REPLACE TABLE Customers (
    CustomerID INT AUTOINCREMENT PRIMARY KEY,
    Name STRING,
    Industry STRING,
    DurationAsCustomer INT -- Duration in years
);

-- Insert dummy data
INSERT INTO Customers (Name, Industry, DurationAsCustomer) VALUES
    ('Acme Corp', 'Technology', 5),
    ('Greenfield Logistics', 'Transportation', 3),
    ('Summit Financial', 'Finance', 7),
    ('Bright Horizons Marketing', 'Marketing', 2),
    ('Everest Publishing', 'Publishing', 4),
    ('Insight Consulting Group', 'Consulting', 6);

-- Verify the data
SELECT * FROM Customers;

-- Create a clone of the Customers table
CREATE OR REPLACE TABLE Customers_Dev CLONE Customers;

-- Verify the cloned table
SELECT * FROM Customers_Dev;

-- Update the cloned table to convert DurationAsCustomer from years to months
UPDATE Customers_Dev
SET DurationAsCustomer = DurationAsCustomer * 12;

-- Verify the update
SELECT * FROM Customers_Dev;

-- Now that we've made the appropriate updates, tested in our Dev clone, we can promote that up to production. We do this by swapping them. 
ALTER TABLE Customers_Dev SWAP WITH Customers;

-- let's confirm the production customers table has the updated column in place
SELECT * FROM Customers; 

-- We now see that the Customer_Dev table has the "DurationAsCustomer" in years instead of months. We can drop this table. 
SELECT * FROM Customers_Dev;

-- looks great, let's now drop the Development Table. We can always recreate another clone in the future for testing. 
DROP TABLE Customers_Dev;

-- END of demo script. Since this was a demo. Let's clean up the environment and drop the Demo database  to clean up our account. 
DROP DATABASE DEMO_DB;*
���� 2cd666224db83868b2fe39296c8556c7
�=
5setup_no/semi_structured/hcls_org_nestedjson_demo.sql�</*=============================================================================
  SNOWFLAKE SEMI-STRUCTURED DATA DEMO — QUERY WALKTHROUGH
  Healthcare Provider JSON Traversal
  
  Prerequisites: Run semi_structured_setup.sql first.
  
  This script demonstrates how Snowflake queries JSON data stored in VARIANT
  columns — starting with simple flat JSON, then progressing to deeply nested
  structures using LATERAL FLATTEN.
=============================================================================*/

USE WAREHOUSE WH_XS;


-- ============================================================================
-- SECTION 1: LOAD DATA — Create Tables and COPY INTO
-- ============================================================================

CREATE OR REPLACE TABLE  DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW (raw_data VARIANT);

COPY INTO DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW
FROM @DEMO.SEMI_STRUCTURED_DEMO.JSON_STAGE/provider_nested.json
FILE_FORMAT = (TYPE = 'JSON');

SELECT *
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW;


-- ============================================================================
-- NESTED JSON — 3-Level Organization Document (1 row, 2,000 providers)
-- ============================================================================
-- The entire Metro Health System is stored as a single JSON document:
--
--   Organization (level 0)
--     └── locations[] (level 1)  — 10 facilities
--           └── departments[] (level 2)  — 5-8 per location
--                 └── providers[] (level 3)  — ~2,000 total
--
-- We use LATERAL FLATTEN to "unroll" each nested array into rows.
-- ============================================================================

-- 3a. Level 0 — Organization metadata (no FLATTEN needed)
--     Simple dot notation reaches top-level fields
SELECT
    raw_data:organization:org_id::STRING         AS org_id,
    raw_data:organization:name::STRING           AS org_name,
    raw_data:organization:type::STRING           AS org_type,
    raw_data:organization:founded_year::NUMBER    AS founded,
    raw_data:organization:ceo::STRING            AS ceo,
    raw_data:organization:total_employees::NUMBER AS total_employees,
    raw_data:organization:website::STRING         AS website,
    raw_data
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW;

-- 3b. Level 1 — Locations (single LATERAL FLATTEN)
--     FLATTEN explodes the locations[] array: 1 row per facility
SELECT
    loc.value:location_id::STRING    AS location_id,
    loc.value:facility_name::STRING  AS facility_name,
    loc.value:address::STRING        AS address,
    loc.value:city::STRING           AS city,
    loc.value:state::STRING          AS state,
    loc.value:zip::STRING            AS zip,
    loc.value:bed_count::NUMBER      AS bed_count,
    loc.value:trauma_level::STRING   AS trauma_level,
    raw_data:organization:locations  AS loc 
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW,
    LATERAL FLATTEN(input => raw_data:organization:locations) loc;

-- 3c. Level 2 — Departments (double LATERAL FLATTEN)
--     First FLATTEN on locations, then FLATTEN on departments within each
SELECT
    loc.value:facility_name::STRING  AS facility,
    dept.value:dept_id::STRING       AS dept_id,
    dept.value:name::STRING          AS department,
    dept.value:floor::NUMBER         AS floor,
    dept.value:phone::STRING         AS phone,
    dept.value:accepting_referrals::BOOLEAN AS accepting_referrals,
    ARRAY_SIZE(dept.value:providers) AS provider_count
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW,
    LATERAL FLATTEN(input => raw_data:organization:locations) loc,
    LATERAL FLATTEN(input => loc.value:departments) dept;

-- 3d. Level 3 — Providers (triple LATERAL FLATTEN)
--     Three FLATTEN calls to reach the innermost array
SELECT
    loc.value:facility_name::STRING           AS facility,
    dept.value:name::STRING                   AS department,
    prov.value:provider_id::NUMBER            AS provider_id,
    prov.value:name::STRING                   AS provider_name,
    prov.value:credential::STRING             AS credential,
    prov.value:role::STRING                   AS role,
    prov.value:patients_seen_monthly::NUMBER  AS monthly_patients,
    prov.value:avg_patient_rating::FLOAT      AS rating
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW,
    LATERAL FLATTEN(input => raw_data:organization:locations) loc,
    LATERAL FLATTEN(input => loc.value:departments) dept,
    LATERAL FLATTEN(input => dept.value:providers) prov;

-- 3e. Full denormalized view — all 3 levels flattened into relational columns
--     One query turns a nested JSON document into
--     a flat, joinable result set with data from every level
SELECT
    raw_data:organization:name::STRING        AS organization,
    loc.value:facility_name::STRING           AS facility,
    loc.value:city::STRING                    AS city,
    loc.value:state::STRING                   AS state,
    loc.value:bed_count::NUMBER               AS facility_beds,
    dept.value:name::STRING                   AS department,
    dept.value:floor::NUMBER                  AS floor,
    prov.value:provider_id::NUMBER            AS provider_id,
    prov.value:name::STRING                   AS provider_name,
    prov.value:credential::STRING             AS credential,
    prov.value:role::STRING                   AS role,
    prov.value:gender::STRING                 AS gender,
    prov.value:years_experience::NUMBER       AS years_exp,
    prov.value:patients_seen_monthly::NUMBER  AS monthly_patients,
    prov.value:accepting_new_patients::BOOLEAN AS accepting,
    prov.value:avg_patient_rating::FLOAT      AS rating
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW,
    LATERAL FLATTEN(input => raw_data:organization:locations) loc,
    LATERAL FLATTEN(input => loc.value:departments) dept,
    LATERAL FLATTEN(input => dept.value:providers) prov;

-- 3f. Aggregation on nested data — providers per department per facility
SELECT
    loc.value:facility_name::STRING           AS facility,
    dept.value:name::STRING                   AS department,
    COUNT(*)                                  AS provider_count,
    ROUND(AVG(prov.value:patients_seen_monthly::NUMBER), 0) AS avg_monthly_patients,
    ROUND(AVG(prov.value:avg_patient_rating::FLOAT), 2)     AS avg_rating
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW,
    LATERAL FLATTEN(input => raw_data:organization:locations) loc,
    LATERAL FLATTEN(input => loc.value:departments) dept,
    LATERAL FLATTEN(input => dept.value:providers) prov
GROUP BY 1, 2
ORDER BY facility, avg_rating DESC;

-- 3g. Aggregation by location — facility-level summary
SELECT
    loc.value:facility_name::STRING           AS facility,
    loc.value:city::STRING                    AS city,
    loc.value:state::STRING                   AS state,
    COUNT(*)                                  AS total_providers,
    SUM(CASE WHEN prov.value:role::STRING = 'Attending' THEN 1 ELSE 0 END) AS attendings,
    ROUND(AVG(prov.value:years_experience::NUMBER), 1) AS avg_years_exp,
    ROUND(AVG(prov.value:avg_patient_rating::FLOAT), 2) AS avg_rating
FROM DEMO.SEMI_STRUCTURED_DEMO.PROVIDER_NESTED_RAW,
    LATERAL FLATTEN(input => raw_data:organization:locations) loc,
    LATERAL FLATTEN(input => loc.value:departments) dept,
    LATERAL FLATTEN(input => dept.value:providers) prov
GROUP BY 1, 2, 3
ORDER BY total_providers DESC;


-- ============================================================================
-- CLEANUP
-- ============================================================================

--Drop all created objects in the schema. 
DROP SCHEMA DEMO.SEMI_STRUCTURED_DEMO;
*
���� 21351e0218e5e701ccb753114e9480e1
�J
6setup_no/semi_structured/hcls_org_nestedjson_setup.sql�I/*=============================================================================
  SNOWFLAKE SEMI-STRUCTURED DATA DEMO — SETUP SCRIPT
  Healthcare Provider JSON Traversal
  
  Run this script FIRST to create all objects and generate data.
  Then use semi_structured_demo_queries.sql to walk through the demo.
  
  Everything runs inside the Snowflake account — no local files needed.
=============================================================================*/

-- ============================================================================
-- SECTION 1: SETUP — Schema, Stage, File Format
-- ============================================================================

CREATE WAREHOUSE IF NOT EXISTS WH_XS
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 30
    AUTO_RESUME = TRUE;

USE WAREHOUSE WH_XS;

CREATE DATABASE IF NOT EXISTS DEMO;
CREATE OR REPLACE SCHEMA DEMO.SEMI_STRUCTURED_DEMO;

CREATE OR REPLACE STAGE DEMO.SEMI_STRUCTURED_DEMO.JSON_STAGE
    DIRECTORY = (ENABLE = TRUE);

-- ============================================================================
-- SECTION 2: STORED PROCEDURE — Generate Nested JSON Data
-- ============================================================================

-- Generate 3-level nested organization document
CREATE OR REPLACE PROCEDURE DEMO.SEMI_STRUCTURED_DEMO.GENERATE_NESTED_PROVIDER_JSON()
RETURNS STRING
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'run'
AS
$$
import json
import random
import io

def run(session):
    random.seed(99)

    first_names_m = ["James","Robert","John","Michael","David","William","Richard","Joseph","Thomas","Charles",
                     "Daniel","Matthew","Anthony","Mark","Steven","Andrew","Paul","Joshua","Kenneth","Kevin",
                     "Brian","George","Timothy","Ronald","Edward","Jason","Jeffrey","Ryan","Jacob","Gary"]
    first_names_f = ["Sarah","Maria","Jennifer","Linda","Patricia","Elizabeth","Barbara","Susan","Jessica","Karen",
                     "Lisa","Nancy","Betty","Margaret","Sandra","Ashley","Dorothy","Kimberly","Emily","Donna",
                     "Michelle","Carol","Amanda","Melissa","Deborah","Stephanie","Rebecca","Sharon","Laura","Cynthia"]
    last_names = ["Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis","Rodriguez","Martinez",
                  "Hernandez","Lopez","Gonzalez","Wilson","Anderson","Thomas","Taylor","Moore","Jackson","Martin",
                  "Lee","Perez","Thompson","White","Harris","Sanchez","Clark","Ramirez","Lewis","Robinson",
                  "Walker","Young","Allen","King","Wright","Scott","Torres","Nguyen","Hill","Flores",
                  "Green","Adams","Nelson","Baker","Hall","Rivera","Campbell","Mitchell","Carter","Roberts",
                  "Chen","Patel","Kim","Shah","Singh","Park","Yamamoto","Tanaka","Nakamura","Watanabe"]

    departments_pool = [
        ("Cardiology", 3), ("Dermatology", 2), ("Emergency Medicine", 1),
        ("Endocrinology", 4), ("Family Medicine", 1), ("Gastroenterology", 3),
        ("General Surgery", 2), ("Geriatrics", 4), ("Internal Medicine", 2),
        ("Nephrology", 5), ("Neurology", 3), ("Obstetrics & Gynecology", 2),
        ("Oncology", 4), ("Ophthalmology", 3), ("Orthopedic Surgery", 2),
        ("Pediatrics", 1), ("Psychiatry", 4), ("Pulmonology", 3),
        ("Radiology", 5), ("Rheumatology", 4), ("Urology", 3),
        ("Anesthesiology", 2), ("Critical Care", 1), ("Sports Medicine", 2)
    ]

    locations_data = [
        {"facility_name": "Metro Health Downtown", "city": "Dallas", "state": "TX", "zip": "75201", "address": "100 Medical Pkwy", "bed_count": 450, "trauma_level": "Level I"},
        {"facility_name": "Metro Health Northside", "city": "Dallas", "state": "TX", "zip": "75230", "address": "8500 Hillcrest Rd", "bed_count": 320, "trauma_level": "Level II"},
        {"facility_name": "Metro Health Lakewood", "city": "Houston", "state": "TX", "zip": "77001", "address": "2200 Lakewood Blvd", "bed_count": 280, "trauma_level": "Level II"},
        {"facility_name": "Metro Health Austin Campus", "city": "Austin", "state": "TX", "zip": "78701", "address": "500 University Ave", "bed_count": 400, "trauma_level": "Level I"},
        {"facility_name": "Metro Health Phoenix Center", "city": "Phoenix", "state": "AZ", "zip": "85001", "address": "1200 Camelback Rd", "bed_count": 350, "trauma_level": "Level I"},
        {"facility_name": "Metro Health Denver", "city": "Denver", "state": "CO", "zip": "80201", "address": "700 Colorado Blvd", "bed_count": 300, "trauma_level": "Level II"},
        {"facility_name": "Metro Health Chicago", "city": "Chicago", "state": "IL", "zip": "60601", "address": "333 Michigan Ave", "bed_count": 500, "trauma_level": "Level I"},
        {"facility_name": "Metro Health Atlanta", "city": "Atlanta", "state": "GA", "zip": "30301", "address": "150 Peachtree St", "bed_count": 380, "trauma_level": "Level I"},
        {"facility_name": "Metro Health Miami", "city": "Miami", "state": "FL", "zip": "33101", "address": "900 Biscayne Blvd", "bed_count": 420, "trauma_level": "Level I"},
        {"facility_name": "Metro Health Seattle", "city": "Seattle", "state": "WA", "zip": "98101", "address": "600 Pike St", "bed_count": 290, "trauma_level": "Level II"}
    ]

    roles = ["Attending", "Resident", "Fellow", "Nurse Practitioner", "Physician Assistant"]
    credentials = ["MD", "DO", "MD, PhD", "MD, FACC", "DO, MBA", "MD, MPH", "NP", "PA-C"]

    provider_id = 5001
    total_providers = 0
    target = 2000

    locations = []
    providers_per_location = target // len(locations_data)
    remainder = target % len(locations_data)

    for loc_idx, loc in enumerate(locations_data):
        loc_provider_count = providers_per_location + (1 if loc_idx < remainder else 0)
        num_depts = random.randint(5, 8)
        selected_depts = random.sample(departments_pool, num_depts)

        providers_per_dept = loc_provider_count // num_depts
        dept_remainder = loc_provider_count % num_depts

        departments = []
        for dept_idx, (dept_name, default_floor) in enumerate(selected_depts):
            dept_prov_count = providers_per_dept + (1 if dept_idx < dept_remainder else 0)
            providers_list = []
            for _ in range(dept_prov_count):
                gender = random.choice(["M", "F"])
                fn = random.choice(first_names_m) if gender == "M" else random.choice(first_names_f)
                ln = random.choice(last_names)
                role = random.choice(roles)
                cred = random.choice(credentials)
                if role in ("Nurse Practitioner",):
                    cred = "NP"
                elif role in ("Physician Assistant",):
                    cred = "PA-C"

                providers_list.append({
                    "provider_id": provider_id,
                    "name": f"Dr. {fn} {ln}" if cred not in ("NP", "PA-C") else f"{fn} {ln}, {cred}",
                    "credential": cred,
                    "role": role,
                    "gender": gender,
                    "years_experience": random.randint(1, 30),
                    "patients_seen_monthly": random.randint(40, 200),
                    "accepting_new_patients": random.choice([True, True, True, False]),
                    "avg_patient_rating": round(random.uniform(3.0, 5.0), 1)
                })
                provider_id += 1
                total_providers += 1

            departments.append({
                "dept_id": f"DEPT-{loc_idx * 100 + dept_idx + 10}",
                "name": dept_name,
                "floor": default_floor,
                "phone": f"555-{random.randint(100,999)}-{random.randint(1000,9999)}",
                "accepting_referrals": random.choice([True, True, False]),
                "providers": providers_list
            })

        locations.append({
            "location_id": f"LOC-{100 + loc_idx}",
            "facility_name": loc["facility_name"],
            "address": loc["address"],
            "city": loc["city"],
            "state": loc["state"],
            "zip": loc["zip"],
            "bed_count": loc["bed_count"],
            "trauma_level": loc["trauma_level"],
            "departments": departments
        })

    org_doc = {
        "organization": {
            "org_id": "ORG-5001",
            "name": "Metro Health System",
            "type": "Integrated Health Network",
            "founded_year": 1985,
            "ceo": "Dr. Patricia Armstrong",
            "total_employees": 15200,
            "website": "https://www.metrohealth.org",
            "locations": locations
        }
    }

    json_bytes = json.dumps(org_doc, indent=2).encode("utf-8")
    buf = io.BytesIO(json_bytes)

    session.file.put_stream(
        buf,
        "@DEMO.SEMI_STRUCTURED_DEMO.JSON_STAGE/provider_nested.json",
        auto_compress=False,
        overwrite=True
    )

    return f"Successfully generated nested org doc with {total_providers} providers across {len(locations)} locations and uploaded to @JSON_STAGE/provider_nested.json"
$$;

-- ============================================================================
-- SECTION 3: GENERATE DATA — Run Stored Procedures
-- ============================================================================

CALL DEMO.SEMI_STRUCTURED_DEMO.GENERATE_NESTED_PROVIDER_JSON();

LIST @DEMO.SEMI_STRUCTURED_DEMO.JSON_STAGE;

*
���� 891c111974eeab6ccefec82e36aab45c
�1
setup_yes/cortex_functions.sql�0/***********************************************************************
  USE CORTEX LLM FUNCTIONS: 
    -- COMPLETE 
    -- CLASSIFY_TEXT 
    -- EXTRACT_ANSWER 
    -- PARSE_DOCUMENT 
    -- SENTIMENT
    -- SUMMARIZE 
    -- TRANSLATE 
    -- EMBED_TEXT_768
    -- EMBED_TEXT_1024
************************************************************************/
USE ROLE ACCOUNTADMIN;
USE DATABASE DEMO; 
USE SCHEMA DEMO; 
USE WAREHOUSE wh_small; 

/***********************************************************************
  COMPLETE 
************************************************************************/
SELECT SNOWFLAKE.CORTEX.AI_COMPLETE('llama3.1-405b', 'Who was the tallest US President?') AS response ;
/***********************************************************************
  TRANSLATE 
************************************************************************/
SELECT 
    EXTRACTED_TEXT AS GERMAN_TEXT,
    SNOWFLAKE.CORTEX.TRANSLATE(GERMAN_TEXT, 'de', 'en') AS ENGLISH_TRANSLATION
FROM DEMO.DEMO.WHISPER_GERMAN_AUDIO;

/***********************************************************************
  CLASSIFY_TEXT  
************************************************************************/
--EXAMPLE 1
CREATE OR REPLACE TEMPORARY TABLE text_classification_table AS
SELECT 'one day I will see the world' AS input 
UNION ALL
SELECT 'my lobster bisque is second to none';

SELECT *
FROM text_classification_table;

SELECT input,
       SNOWFLAKE.CORTEX.CLASSIFY_TEXT(input, ['travel', 'cooking', 'dancing'])['label']::varchar as classification
FROM text_classification_table;


--EXAMPLE 2
CREATE OR REPLACE TEMPORARY TABLE text_classification_table AS
SELECT 'France' AS input, ['North America', 'Europe', 'Asia'] AS classes
UNION ALL 
SELECT 'Singapore', ['North America', 'Europe', 'Asia'];

SELECT *
FROM text_classification_table;

SELECT input,
       classes,
       SNOWFLAKE.CORTEX.CLASSIFY_TEXT(input, classes)['label']::varchar as classification
FROM text_classification_table;

/***********************************************************************
  SENTIMENT, SUMMARIZE, CLASSIFY_TEXT, TRANSLATE   
************************************************************************/
SELECT id, transcript
FROM demo.demo.call_transcripts;


--RUN INSIDE CTE FIRST, THEN RUN ENTIRE QUERY. 
CREATE OR REPLACE TRANSIENT TABLE DEMO.DEMO.TRANSCRIPT_INFO AS
SELECT 
    ID, 
    TRANSCRIPT,
    AI_COMPLETE(
        model => 'claude-3-5-sonnet',
        prompt => CONCAT(
            'What is the first name of the call center rep from XYZ Corp from this transcript? ','<transcript>',TRANSCRIPT,'</transcript>'),
        response_format => {
            'type': 'json',
            'schema': {
                'type': 'object',
                'properties': {
                    'name': {'type': 'string'}
                }
            }
        }):name::string as rep_name,
    SNOWFLAKE.CORTEX.SENTIMENT(TRANSCRIPT) AS sentiment_score,
    SNOWFLAKE.CORTEX.SUMMARIZE(TRANSCRIPT) AS summary,
    --SNOWFLAKE.CORTEX.TRANSLATE(TRANSCRIPT, 'en', 'es') AS spanish_translation,  
FROM 
    demo.demo.call_transcripts
;

SELECT *
FROM DEMO.DEMO.TRANSCRIPT_INFO;

SELECT 
    REP_NAME,
    AVG(SENTIMENT_SCORE) AS AVG_SENTIMENT_SCORE
FROM DEMO.DEMO.TRANSCRIPT_INFO
GROUP BY 
    REP_NAME
ORDER BY 
    AVG_SENTIMENT_SCORE;

SELECT AI_AGG(TRANSCRIPT, 'Summarize the top 3 most common complaints about our product. I am looking for themes.')
FROM DEMO.DEMO.TRANSCRIPT_INFO
WHERE SENTIMENT_SCORE < 0.5;

SELECT 
    *,
    SNOWFLAKE.CORTEX.AI_COMPLETE('mistral-large2', CONCAT('Give me one sentence on the most negative thing the customer said in this transcript: <transcript>', TRANSCRIPT, '</transcript> Give me one sentence in the customers exact words')) AS negative_comment  
FROM DEMO.DEMO.TRANSCRIPT_INFO 
WHERE
    sentiment_score < .3;

/***********************************************************************
  EMBED_TEXT_768
************************************************************************/
-- Create the products table
CREATE OR REPLACE TEMPORARY TABLE products (
    ProductID INT PRIMARY KEY,
    ProductName STRING,
    ProductDescription STRING
);

-- Insert sample data
INSERT INTO products (ProductID, ProductName, ProductDescription) VALUES
    (1001, 'Wireless Noise-Canceling Headphones', 'Premium over-ear Bluetooth headphones with active noise cancellation, 30-hour battery life, and immersive sound quality.'),
    (2002, 'Organic Coffee Beans - Dark Roast', 'Rich and bold 100% Arabica coffee beans sourced from Colombia, freshly roasted for a smooth and full-bodied flavor.'),
    (3003, 'Ergonomic Office Chair', 'Adjustable mesh office chair with lumbar support, breathable fabric, and a reclining backrest for all-day comfort.');

SELECT 
    ProductID,
    ProductName,
    ProductDescription,
    --SNOWFLAKE.CORTEX.EMBED_TEXT_768('e5-base-v2', ProductDescription),
    VECTOR_COSINE_SIMILARITY(SNOWFLAKE.CORTEX.EMBED_TEXT_768('e5-base-v2', 'A natural morning brew from South America. Crafted for a rich, satisfying taste.'), SNOWFLAKE.CORTEX.EMBED_TEXT_768('e5-base-v2', ProductDescription)) AS Similarity,
FROM products
QUALIFY ROW_NUMBER() OVER (ORDER BY Similarity DESC) = 1
;


/***********************************************************************
  Cleanup
************************************************************************/



/***********************************************************************
  Script to load call_transcripts table from stage.
  Not needed unless the call_transcripts table somehow gets deleted. 
************************************************************************/
/*
CREATE TABLE call_transcripts (
id int,
transcript text,
insert_time text 
);

CREATE OR REPLACE FILE FORMAT csv_file_format
    TYPE = 'CSV'
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER = 1
    TRIM_SPACE = TRUE;

-- Make sure the data is in the internal stage 
ls @test; 

COPY INTO call_transcripts
FROM @test/CALLS_TRANSCRIPT.csv
FILE_FORMAT = (FORMAT_NAME = 'csv_file_format');


SELECT 
    ID, 
    TRANSCRIPT
FROM
    call_transcripts;
*/

/***********************************************************************
  End
************************************************************************/





*
���� fdf95de9d3423c7d4d90938608a83f7d
�
Bsetup_yes/ingestion/copy_snowpipe/iceberg/iceberg_load_titanic.sql�

/***********************************************************************
DEMO: Loading data into Snowflake-managed Iceberg tables using COPY INTO
with different LOAD_MODE options, Tasks, Snowpipe, and Schema Evolution.

Flow: ADD_FILES_REFERENCE (+ Task)
      -> ADD_FILES_COPY (INFER_SCHEMA, Parquet)
      -> FULL_INGEST (Parquet -> VARIANT + Snowpipe + Dynamic Table + Schema Evolution)
      -> Query Stage Directly
      -> FULL_INGEST (CSV)

  Feature                  | FULL_INGEST       | ADD_FILES_COPY    | ADD_FILES_REFERENCE
  -------------------------+-------------------+-------------------+--------------------
  File formats             | All (CSV,JSON,..) | Parquet only      | Parquet only
  Rewrites data            | Yes               | No (binary copy)  | No (zero-copy)
  Extra storage cost       | Yes               | Yes (copied files) | No
  MATCH_BY_COLUMN_NAME     | CASE_INSENSITIVE  | CASE_SENSITIVE    | CASE_SENSITIVE
  Transformations          | Supported         | Not supported     | Not supported
  Files under base loc     | Not required      | Not required      | Required
  Snowpipe support         | Yes               | Yes               | No

External Volume: S3SNOWFLAKEICEBERG
  Storage Base URL: s3://capstone-timjones/snowflake-iceberg/

Stage paths:
  ADD_FILES_REFERENCE : @iceberg_stage/snowflake-iceberg/iceberg_demo/titanic_files/
    initial files for demo start: titanic.parquet
  FULL_INGEST / ADD_FILES_COPY : @iceberg_stage/titanic_data_files/
    initial files for demo start: titanic.parquet, titanic_no_cabin.parquet, titanic_with_city.parquet, titanic.csv
************************************************************************/

/***********************************************************************
 SET CONTEXT, CREATE STAGE, CREATE FILE FORMATS
************************************************************************/
USE ROLE ACCOUNTADMIN;

CREATE DATABASE IF NOT EXISTS ETL_TESTING;
CREATE SCHEMA IF NOT EXISTS ETL_TESTING.ICEBERG_DEMO;

USE DATABASE ETL_TESTING;
USE SCHEMA ICEBERG_DEMO;

CREATE OR REPLACE STAGE iceberg_stage
  STORAGE_INTEGRATION = capstone_timjones_storageintegration
  URL = 's3://capstone-timjones/';

CREATE OR REPLACE FILE FORMAT iceberg_csv_format
  TYPE = CSV
  PARSE_HEADER = TRUE
  FIELD_OPTIONALLY_ENCLOSED_BY = '"';

CREATE OR REPLACE FILE FORMAT iceberg_parquet_format
  TYPE = PARQUET
  USE_VECTORIZED_SCANNER = TRUE;

LIST @iceberg_stage/snowflake-iceberg/iceberg_demo/titanic_files/;
LIST @iceberg_stage/titanic_data_files/;

/***********************************************************************
OPTION 1: ADD_FILES_REFERENCE + Task
  Zero-copy. Snowflake registers the original Parquet files in the
  Iceberg metadata without copying or rewriting them. No extra storage.

  KEY CONSTRAINT: Source files must already be under the table's
  BASE_LOCATION. BASE_LOCATION = 'iceberg_demo/titanic_files/' maps to
  s3://capstone-timjones/snowflake-iceberg/iceberg_demo/titanic_files/
  which matches the stage path — add files here during the demo.

  NOTE: Snowpipe does NOT support ADD_FILES_REFERENCE. Instead, we use
  a Snowflake Task that polls every 10 seconds for new Parquet files.
  COPY INTO load history ensures each file is registered exactly once.

  This section demonstrates:
    Step 1 - Infer schema, create table, initial load
    Step 2 - Task for continuous polling (10 second interval)
************************************************************************/

/***********************************************************************
  Step 1: Infer schema, create table, and load via ADD_FILES_REFERENCE.
************************************************************************/

--show infer schema 
SELECT *
  FROM TABLE(
    INFER_SCHEMA(
      LOCATION => '@iceberg_stage/snowflake-iceberg/iceberg_demo/titanic_files/'
      ,FILE_FORMAT => 'iceberg_parquet_format'
      ,FILES => ('titanic.parquet')
      ,KIND => 'ICEBERG'
    )
  );


--create the table. 
CREATE OR REPLACE ICEBERG TABLE titanic_iceberg_1
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
      FROM TABLE(
        INFER_SCHEMA(
          LOCATION => '@iceberg_stage/snowflake-iceberg/iceberg_demo/titanic_files/'
          ,FILE_FORMAT => 'iceberg_parquet_format'
          ,FILES => ('titanic.parquet')
          ,KIND => 'ICEBERG'
        )
      )
  )
  CATALOG = 'SNOWFLAKE'
  EXTERNAL_VOLUME = 'S3SNOWFLAKEICEBERG'
  BASE_LOCATION = 'iceberg_demo/titanic_files/'
  ICEBERG_VERSION = 3;

DESCRIBE TABLE titanic_iceberg_1;
SELECT * FROM titanic_iceberg_1;

COPY INTO titanic_iceberg_1
  FROM @iceberg_stage/snowflake-iceberg/iceberg_demo/titanic_files/
  FILES = ('titanic.parquet')
  FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
  LOAD_MODE = ADD_FILES_REFERENCE
  MATCH_BY_COLUMN_NAME = CASE_SENSITIVE;

SELECT * FROM titanic_iceberg_1;

/***********************************************************************
  Step 2: Task — polls every 10 seconds (for the demo) for new Parquet files and
  loads them via ADD_FILES_REFERENCE. COPY INTO load history ensures
  each file is registered exactly once (no duplicates).
************************************************************************/

CREATE OR REPLACE TASK iceberg_reference_task
  SCHEDULE = '10 SECOND'
  USER_TASK_MANAGED_INITIAL_WAREHOUSE_SIZE = 'XSMALL'
  AS
    COPY INTO titanic_iceberg_1
    FROM @iceberg_stage/snowflake-iceberg/iceberg_demo/titanic_files/
    PATTERN = '.*\.parquet$'
    FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
    LOAD_MODE = ADD_FILES_REFERENCE
    MATCH_BY_COLUMN_NAME = CASE_SENSITIVE;

ALTER TASK iceberg_reference_task RESUME;

SHOW TASKS;

--ADD FILES
--add titanic2.parquet, check, then add titanic3.parquet. Show ingestion twice.

SELECT *
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
  SCHEDULED_TIME_RANGE_START => DATEADD('hour', -1, CURRENT_TIMESTAMP()),
  TASK_NAME => 'ICEBERG_REFERENCE_TASK'
));

SELECT * FROM titanic_iceberg_1;


/***********************************************************************
OPTION 2: ADD_FILES_COPY (Parquet)
  Binary-copies Iceberg-compatible Parquet files into the table's base
  location without scanning or rewriting the data. Requires Parquet.
  Schema is inferred directly from the source Parquet file.

  Step 1 - INFER_SCHEMA on Parquet with KIND => 'ICEBERG'
  Step 2 - Create Iceberg table using INFER_SCHEMA template
  Step 3 - COPY INTO with ADD_FILES_COPY
************************************************************************/

--show infer schema again.
SELECT *
  FROM TABLE(
    INFER_SCHEMA(
      LOCATION => '@iceberg_stage/titanic_data_files/'
      ,FILE_FORMAT => 'iceberg_parquet_format'
      ,FILES => ('titanic.parquet')
      ,KIND => 'ICEBERG'
    )
  );

--create table. 
CREATE OR REPLACE ICEBERG TABLE titanic_iceberg_2
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
      FROM TABLE(
        INFER_SCHEMA(
          LOCATION => '@iceberg_stage/titanic_data_files/'
          ,FILE_FORMAT => 'iceberg_parquet_format'
          ,FILES => ('titanic.parquet')
          ,KIND => 'ICEBERG'
        )
      )
  )
  CATALOG = 'SNOWFLAKE'
  EXTERNAL_VOLUME = 'S3SNOWFLAKEICEBERG'
  BASE_LOCATION = 'titanic_iceberg_2/'
  ICEBERG_VERSION = 3;

DESCRIBE TABLE titanic_iceberg_2;

--manual copy into for simplicity.
COPY INTO titanic_iceberg_2
  FROM @iceberg_stage/titanic_data_files/
  FILES = ('titanic.parquet')
  FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
  LOAD_MODE = ADD_FILES_COPY
  MATCH_BY_COLUMN_NAME = CASE_SENSITIVE;

SELECT * FROM titanic_iceberg_2;

--NOTE: ALL THESE ICEBERG TABLES CAN BE QUERIES BY EXTERNAL ENGINES. READ/WRITE.
--https://docs.snowflake.com/en/user-guide/tables-iceberg-access-using-external-query-engine-snowflake-horizon

/***********************************************************************
OPTION 3: FULL_INGEST (Parquet -> VARIANT) + Snowpipe + Dynamic Table
  FULL_INGEST supports transformations — Snowflake auto-wraps each
  Parquet row into a single VARIANT column on ingest. A Dynamic Iceberg
  Table then flattens the raw VARIANT into typed columns.

  This section demonstrates:
    Step 1 - Create VARIANT table, load titanic.parquet manually
    Step 2 - Create Dynamic Table (1 min lag, flattens VARIANT)
    Step 3 - Create Snowpipe (FULL_INGEST) + configure SQS
    Step 4 - Drop titanic2 & titanic3 into S3; watch Dynamic Table auto-refresh
    Step 5 - Schema Evolution (FULL_INGEST detects column changes via Snowpipe)
************************************************************************/

/***********************************************************************
  Step 1: Create VARIANT landing table and load titanic.parquet via
  FULL_INGEST. Snowflake auto-wraps each Parquet row as VARIANT.
************************************************************************/

CREATE OR REPLACE ICEBERG TABLE titanic_iceberg_3 (
    data VARIANT
)
  CATALOG = 'SNOWFLAKE'
  EXTERNAL_VOLUME = 'S3SNOWFLAKEICEBERG'
  BASE_LOCATION = 'titanic_iceberg_3/'
  ICEBERG_VERSION = 3;

COPY INTO titanic_iceberg_3
  FROM @iceberg_stage/titanic_data_files/
  FILES = ('titanic.parquet')
  FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
  LOAD_MODE = FULL_INGEST;

SELECT * FROM titanic_iceberg_3;

/***********************************************************************
  Step 2: Dynamic Table — flattens the VARIANT landing table into typed
  columns. Refreshes automatically every 1 minute.
************************************************************************/

CREATE OR REPLACE DYNAMIC ICEBERG TABLE titanic_iceberg_3_flat
  TARGET_LAG = '1 minute'
  WAREHOUSE = wh_xs
  REFRESH_MODE = AUTO
  INITIALIZE = ON_CREATE
  CATALOG = 'SNOWFLAKE'
  EXTERNAL_VOLUME = 'S3SNOWFLAKEICEBERG'
  BASE_LOCATION = 'titanic_iceberg_3_flat/'
  ICEBERG_VERSION = 3
  AS
    SELECT
         data:PassengerId::INT    AS PassengerId
        ,data:Survived::INT       AS Survived
        ,data:Pclass::INT         AS Pclass
        ,data:Name::VARCHAR       AS Name
        ,data:Sex::VARCHAR        AS Sex
        ,data:Age::FLOAT          AS Age
        ,data:SibSp::INT          AS SibSp
        ,data:Parch::INT          AS Parch
        ,data:Ticket::VARCHAR     AS Ticket
        ,data:Fare::FLOAT         AS Fare
        ,data:Cabin::VARCHAR      AS Cabin
        ,data:Embarked::VARCHAR   AS Embarked
        ,data                     AS raw_data
    FROM titanic_iceberg_3;

SELECT COUNT(*) AS rows_materialized FROM titanic_iceberg_3_flat;
SELECT * FROM titanic_iceberg_3_flat;

/***********************************************************************
  Step 3: Create Snowpipe (FULL_INGEST). Copy the SQS ARN and configure
  S3 bucket event notifications, then drop files to trigger auto-ingest.
************************************************************************/

CREATE OR REPLACE PIPE iceberg_copy_pipe
  AUTO_INGEST = TRUE
  AS
    COPY INTO titanic_iceberg_3
    FROM @iceberg_stage/titanic_data_files/
    PATTERN = '.*\.parquet$'
    FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
    LOAD_MODE = FULL_INGEST;

SHOW PIPES;
SELECT "name", "notification_channel" AS sqs_queue
FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));

SELECT PARSE_JSON(SYSTEM$PIPE_STATUS('iceberg_copy_pipe'));
--Show Pipe history in UI. Db = ETL TESTING, Schema = Iceberg_DEMO

/***********************************************************************
  Step 4: Drop titanic2.parquet then titanic3.parquet into S3 one at a
  time. The pipe ingests each file; watch the Dynamic Table row count
  grow after each 1 minute refresh.
************************************************************************/

--ADD FILES
-- After titanic2/3.parquet lands. Can do them both at the same time or sequentially.
SELECT * FROM titanic_iceberg_3;
SELECT * FROM titanic_iceberg_3_flat;

/***********************************************************************
  Step 5: Schema Evolution — FULL_INGEST detects column changes when
  ENABLE_SCHEMA_EVOLUTION = TRUE and MATCH_BY_COLUMN_NAME = CASE_SENSITIVE
  are set. Two manual COPY INTO statements load each schema-evolved file.

  Files at @iceberg_stage/titanic_data_files/:
    - titanic_no_cabin.parquet   (Cabin column removed — 11 columns)
    - titanic_with_city.parquet  (Embarked_City column added — 13 columns)
************************************************************************/

CREATE OR REPLACE ICEBERG TABLE titanic_iceberg_3b
  ENABLE_SCHEMA_EVOLUTION = TRUE
  USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
      FROM TABLE(
        INFER_SCHEMA(
          LOCATION => '@iceberg_stage/titanic_data_files/'
          ,FILE_FORMAT => 'iceberg_parquet_format'
          ,FILES => ('titanic.parquet')
          ,KIND => 'ICEBERG'
        )
      )
  )
  CATALOG = 'SNOWFLAKE'
  EXTERNAL_VOLUME = 'S3SNOWFLAKEICEBERG'
  BASE_LOCATION = 'titanic_iceberg_3b/'
  ICEBERG_VERSION = 3;

-- Ingest inital data. Manual for demo. 
COPY INTO titanic_iceberg_3b
  FROM @iceberg_stage/titanic_data_files/
  FILES = ('titanic.parquet')
  FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
  LOAD_MODE = FULL_INGEST
  MATCH_BY_COLUMN_NAME = CASE_SENSITIVE;

SELECT * FROM titanic_iceberg_3b ORDER BY "Cabin";


-- Step 5a: Load titanic_no_cabin.parquet — Cabin column removed.
-- Schema evolution drops the NOT NULL constraint on Cabin.
COPY INTO titanic_iceberg_3b
  FROM @iceberg_stage/titanic_data_files/
  FILES = ('titanic_no_cabin.parquet')
  FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
  LOAD_MODE = FULL_INGEST
  MATCH_BY_COLUMN_NAME = CASE_SENSITIVE;

--demonstrate nulls backfilled.
SELECT * FROM titanic_iceberg_3b ORDER BY "Cabin";

-- Step 5b: Load titanic_with_city.parquet — Embarked_City column added.
-- Schema evolution automatically adds the Embarked_City column.
COPY INTO titanic_iceberg_3b
  FROM @iceberg_stage/titanic_data_files/
  FILES = ('titanic_with_city.parquet')
  FILE_FORMAT = (FORMAT_NAME = 'iceberg_parquet_format')
  LOAD_MODE = FULL_INGEST
  MATCH_BY_COLUMN_NAME = CASE_SENSITIVE;

--demonstrate new column added.
SELECT * FROM titanic_iceberg_3b;
DESCRIBE TABLE titanic_iceberg_3b;
SELECT * FROM titanic_iceberg_3b WHERE "Embarked_City" IS NOT NULL;
SELECT * FROM titanic_iceberg_3b ORDER BY "Embarked_City";

/***********************************************************************
OPTION 4: Query stage directly
  Query Parquet files on the stage without loading them into a table.
  Uses METADATA$ columns for file-level audit info.
************************************************************************/

SELECT
     METADATA$FILENAME AS FILE_NAME
    ,METADATA$FILE_ROW_NUMBER AS FILE_ROW_NUM
    ,METADATA$FILE_CONTENT_KEY
    ,METADATA$FILE_LAST_MODIFIED AS FILE_LAST_MODIFIED_UTC
    ,t.$1:Age::numeric(38,2) AS Age
    ,t.$1:Cabin::varchar AS Cabin
    ,t.$1:Embarked::varchar AS Embarked
    ,t.$1:Fare::numeric(38,2) AS Fare
    ,t.$1:Name::varchar AS Name
    ,t.$1:Parch::int AS Parch
    ,t.$1:PassengerId::int AS PassengerId
    ,t.$1:Pclass::int AS Pclass
    ,t.$1:Sex::varchar AS Sex
    ,t.$1:SibSp::int AS SibSp
    ,t.$1:Survived::int AS Survived
    ,t.$1:Ticket::varchar AS Ticket
FROM @iceberg_stage/titanic_data_files/
(
    PATTERN => '.*titanic\.parquet$',
    FILE_FORMAT => 'iceberg_parquet_format'
) AS t;

/***********************************************************************
OPTION 5: FULL_INGEST (CSV)
  Snowflake scans the CSV, converts it to Iceberg Parquet, and writes
  the data to the table's base location. This is the only LOAD_MODE
  that supports non-Parquet formats (CSV, JSON, Avro, ORC).
************************************************************************/
SELECT *
  FROM TABLE(
    INFER_SCHEMA(
      LOCATION => '@iceberg_stage/titanic_data_files/'
      ,FILE_FORMAT => 'iceberg_csv_format'
      ,FILES => ('titanic.csv')
    )
  );

CREATE OR REPLACE ICEBERG TABLE titanic_iceberg_5 (
     PassengerId  INTEGER
    ,Survived     INTEGER
    ,Pclass       INTEGER
    ,Name         STRING
    ,Sex          STRING
    ,Age          FLOAT
    ,SibSp        INTEGER
    ,Parch        INTEGER
    ,Ticket       STRING
    ,Fare         FLOAT
    ,Cabin        STRING
    ,Embarked     STRING
)
  CATALOG = 'SNOWFLAKE'
  EXTERNAL_VOLUME = 'S3SNOWFLAKEICEBERG'
  BASE_LOCATION = 'titanic_iceberg_5/'
  ICEBERG_VERSION = 3;

--manually copy into. 
COPY INTO titanic_iceberg_5
  FROM @iceberg_stage/titanic_data_files/
  FILES = ('titanic.csv')
  FILE_FORMAT = (FORMAT_NAME = 'iceberg_csv_format')
  LOAD_MODE = FULL_INGEST
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

SELECT * FROM titanic_iceberg_5;

DESCRIBE TABLE titanic_iceberg_5;

/***********************************************************************
  Cleanup
************************************************************************/
ALTER TASK iceberg_reference_task SUSPEND;
DROP TASK IF EXISTS iceberg_reference_task;
DROP PIPE IF EXISTS iceberg_copy_pipe;
DROP ICEBERG TABLE IF EXISTS titanic_iceberg_1;
DROP ICEBERG TABLE IF EXISTS titanic_iceberg_2;
DROP DYNAMIC TABLE IF EXISTS titanic_iceberg_3_flat;
DROP ICEBERG TABLE IF EXISTS titanic_iceberg_3;
DROP ICEBERG TABLE IF EXISTS titanic_iceberg_3b;
DROP ICEBERG TABLE IF EXISTS titanic_iceberg_5;
DROP STAGE IF EXISTS iceberg_stage;
DROP FILE FORMAT IF EXISTS iceberg_parquet_format;
DROP FILE FORMAT IF EXISTS iceberg_csv_format;
*
���� 43006cfdf2be0faad4f3cbca371413f9
�
3setup_yes/geospatial/national_highway/snowflake.yml�definition_version: 2
entities:
  streamlit_app:
    type: streamlit
    main_file: highway_visualization.py
    title: "national_highway"
    artifacts:
      - pyproject.toml
      - highway_visualization.py
      - .streamlit/config.toml
*
ё�� 75f7b11a99fc647054f7960da52dc624
�
!highway-weather-app/snowflake.yml�# created-by: streamlit-in-workspaces; skill-version=1.1.0
definition_version: 2
entities:
  streamlit_app:
    type: streamlit
    query_warehouse: "WH_XS"
    compute_pool: "SYSTEM_COMPUTE_POOL_CPU"
    main_file: streamlit_app.py
    artifacts:
      - pyproject.toml
      - streamlit_app.py
      - .streamlit/config.toml
*
���� fc439c0846463aa48ae93ee1f2684f7a