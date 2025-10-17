import streamlit as st
import redis
import pandas as pd
import time
from datetime import datetime
import plotly.express as px
import plotly.graph_objects as go

# Configuration
REDIS_HOST = 'localhost'
REDIS_PORT = 6379
REDIS_KEY_VIEWED = 'top_viewed_products'
REDIS_KEY_ORDERED = 'top_ordered_products'
REFRESH_INTERVAL = 2  # seconds

# Page configuration
st.set_page_config(
    page_title="Top Products Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="collapsed"
)

# Custom CSS
st.markdown("""
    <style>
    .main {
        padding: 2rem;
    }
    .stMetric {
        background-color: #f0f2f6;
        padding: 1rem;
        border-radius: 0.5rem;
    }
    h1 {
        color: #1f77b4;
        padding-bottom: 1rem;
    }
    h2 {
        color: #ff7f0e;
        padding-top: 1rem;
    }
    </style>
    """, unsafe_allow_html=True)


@st.cache_resource
def get_redis_client():
    """Create Redis client connection"""
    try:
        client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            decode_responses=True
        )
        client.ping()
        return client
    except Exception as e:
        st.error(f"Failed to connect to Redis: {e}")
        return None


def get_top_products(redis_client, key, limit=10):
    """Fetch top products from Redis sorted set"""
    try:
        # Get top products with scores (ZREVRANGE returns highest scores first)
        products = redis_client.zrevrange(key, 0, limit - 1, withscores=True)
        
        if not products:
            return pd.DataFrame(columns=['Rank', 'Product ID', 'Count'])
        
        # Convert to DataFrame
        data = []
        for rank, (product_id, score) in enumerate(products, 1):
            data.append({
                'Rank': rank,
                'Product ID': product_id,
                'Count': int(score)
            })
        
        return pd.DataFrame(data)
    
    except Exception as e:
        st.error(f"Error fetching data from Redis key '{key}': {e}")
        return pd.DataFrame(columns=['Rank', 'Product ID', 'Count'])


def create_bar_chart(df, title, color):
    """Create a horizontal bar chart"""
    if df.empty:
        return None
    
    fig = px.bar(
        df,
        y='Product ID',
        x='Count',
        orientation='h',
        title=title,
        text='Count'
    )
    
    fig.update_traces(
        textposition='outside',
        marker_color=color  # Use solid color
    )
    fig.update_layout(
        height=400,
        showlegend=False,
        yaxis={'categoryorder': 'total ascending'},
        xaxis_title="Total Count",
        yaxis_title="Product ID"
    )
    
    return fig


def create_pie_chart(df, title):
    """Create a pie chart for top products"""
    if df.empty:
        return None
    
    # Take top 5 for pie chart
    top_5 = df.head(5)
    
    fig = px.pie(
        top_5,
        values='Count',
        names='Product ID',
        title=title,
        hole=0.4
    )
    
    fig.update_traces(textposition='inside', textinfo='percent+label')
    fig.update_layout(height=400)
    
    return fig


def main():
    # Header
    st.title("📊 Real-Time Top Products Dashboard")
    st.markdown("**Live tracking of most viewed and ordered products**")
    
    # Connection status
    redis_client = get_redis_client()
    
    if redis_client is None:
        st.error("⚠️ Cannot connect to Redis. Make sure Redis is running at localhost:6379")
        return
    
    # Create placeholder for auto-refresh
    placeholder = st.empty()
    
    # Auto-refresh loop
    while True:
        with placeholder.container():
            # Timestamp
            col1, col2, col3 = st.columns([2, 1, 1])
            with col1:
                st.info(f"🕐 Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            with col2:
                st.metric("Redis Host", f"{REDIS_HOST}:{REDIS_PORT}")
            with col3:
                if st.button("🔄 Refresh Now"):
                    st.rerun()
            
            st.markdown("---")
            
            # Fetch data
            df_viewed = get_top_products(redis_client, REDIS_KEY_VIEWED)
            df_ordered = get_top_products(redis_client, REDIS_KEY_ORDERED)
            
            # Metrics row
            col1, col2, col3, col4 = st.columns(4)
            
            with col1:
                total_viewed = df_viewed['Count'].sum() if not df_viewed.empty else 0
                st.metric("Total Views", f"{total_viewed:,}")
            
            with col2:
                top_viewed_count = df_viewed['Count'].iloc[0] if not df_viewed.empty else 0
                st.metric("Top Viewed Product", f"{top_viewed_count:,}")
            
            with col3:
                total_ordered = df_ordered['Count'].sum() if not df_ordered.empty else 0
                st.metric("Total Orders", f"{total_ordered:,}")
            
            with col4:
                top_ordered_count = df_ordered['Count'].iloc[0] if not df_ordered.empty else 0
                st.metric("Top Ordered Product", f"{top_ordered_count:,}")
            
            st.markdown("---")
            
            # Main content - Two columns
            col_left, col_right = st.columns(2)
            
            # LEFT COLUMN - VIEWED PRODUCTS
            with col_left:
                st.header("👁️ Most Viewed Products")
                
                if df_viewed.empty:
                    st.warning("No data available yet. Start the producer and consumer.")
                else:
                    # Display table
                    st.dataframe(
                        df_viewed,
                        hide_index=True,
                        use_container_width=True,
                        height=400
                    )
                    
                    # Bar chart
                    st.markdown("### View Count Distribution")
                    chart = create_bar_chart(df_viewed, "", "#1f77b4")
                    if chart:
                        st.plotly_chart(chart, use_container_width=True)
                    
                    # Pie chart for top 5
                    st.markdown("### Top 5 Share")
                    pie = create_pie_chart(df_viewed, "")
                    if pie:
                        st.plotly_chart(pie, use_container_width=True)
            
            # RIGHT COLUMN - ORDERED PRODUCTS
            with col_right:
                st.header("🛒 Most Ordered Products")
                
                if df_ordered.empty:
                    st.warning("No data available yet. Start the producer and consumer.")
                else:
                    # Display table
                    st.dataframe(
                        df_ordered,
                        hide_index=True,
                        use_container_width=True,
                        height=400
                    )
                    
                    # Bar chart
                    st.markdown("### Order Count Distribution")
                    chart = create_bar_chart(df_ordered, "", "#ff7f0e")
                    if chart:
                        st.plotly_chart(chart, use_container_width=True)
                    
                    # Pie chart for top 5
                    st.markdown("### Top 5 Share")
                    pie = create_pie_chart(df_ordered, "")
                    if pie:
                        st.plotly_chart(pie, use_container_width=True)
            
            # Footer with instructions
            st.markdown("---")
            with st.expander("ℹ️ How to use this dashboard"):
                st.markdown("""
                ### Quick Start Guide
                
                1. **Start Infrastructure**: `./start_infra.sh start`
                2. **Start Producer**: `./start_producer.sh` (generates events)
                3. **Start Consumer**: `./start_consumer.sh` (aggregates data)
                4. **View Dashboard**: This page (auto-refreshes every 2 seconds)
                
                ### Data Sources
                - **Redis Keys**: `top_viewed_products`, `top_ordered_products`
                - **Update Frequency**: Every 30 seconds from Spark consumer
                - **Window**: 10-minute tumbling windows
                - **Top K**: 10 products per category
                
                ### Legend
                - 👁️ **Views**: Products that users viewed
                - 🛒 **Orders**: Products that users ordered
                """)
        
        # Wait before refresh
        time.sleep(REFRESH_INTERVAL)
        st.rerun()


if __name__ == "__main__":
    main()

