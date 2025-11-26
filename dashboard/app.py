"""
Café Insights Dashboard - Streamlit Application

This dashboard provides comprehensive analytics for café reviews and social media data:
- Sentiment analysis across Google Reviews and Instagram
- Competitive analysis comparing different cafés
- Interactive data exploration with filters and search
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from pathlib import Path
from dotenv import load_dotenv
import os
from sqlalchemy import create_engine, text
from datetime import datetime, timedelta

# -----------------------------------------------------------
# Configuration & Database Connection
# -----------------------------------------------------------

# Load environment variables
BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / "cafe-insights" / ".env"
load_dotenv(dotenv_path=ENV_PATH)

DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")

# Page configuration
st.set_page_config(
    page_title="Café Insights Dashboard",
    page_icon="☕",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for better styling
st.markdown("""
    <style>
    .main {
        padding: 0rem 1rem;
    }
    .stMetric {
        background-color: #f0f2f6;
        padding: 15px;
        border-radius: 10px;
    }
    h1 {
        color: #1f77b4;
        padding-bottom: 10px;
    }
    h2 {
        color: #2c3e50;
        padding-top: 20px;
    }
    .dataframe {
        font-size: 12px;
    }
    </style>
""", unsafe_allow_html=True)

def display_dataframe(df, height=400):
    """Display dataframe using Plotly Table to avoid PyArrow dependency."""
    fig = go.Figure(data=[go.Table(
        header=dict(values=list(df.columns),
                    fill_color='#f0f2f6',
                    align='left'),
        cells=dict(values=[df[col] for col in df.columns],
                   fill_color='white',
                   align='left'))
    ])
    fig.update_layout(height=height, margin=dict(l=0, r=0, t=0, b=0))
    st.plotly_chart(fig, use_container_width=True)

@st.cache_resource
def get_db_engine():
    """Create database engine with connection pooling."""
    try:
        connection_string = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
        engine = create_engine(connection_string, pool_pre_ping=True)
        return engine
    except Exception as e:
        st.error(f"Database connection failed: {e}")
        return None

@st.cache_data(ttl=300)  # Cache for 5 minutes
def load_google_reviews():
    """Load cleaned Google Reviews data."""
    engine = get_db_engine()
    if engine is None:
        return pd.DataFrame()
    
    query = """
    SELECT 
        review_id,
        author_name,
        rating,
        rating_normalized,
        text,
        cleaned_text,
        word_count,
        char_length,
        length_bucket,
        published_at,
        review_age_days,
        place_name,
        place_url,
        sentiment_compound,
        sentiment_label
    FROM google_reviews_cleaned
    ORDER BY published_at DESC
    """
    
    try:
        df = pd.read_sql(query, engine)
        if 'published_at' in df.columns:
            df['published_at'] = pd.to_datetime(df['published_at'])
        return df
    except Exception as e:
        st.warning(f"Could not load Google Reviews: {e}")
        return pd.DataFrame()

@st.cache_data(ttl=300)
def load_instagram_posts():
    """Load cleaned Instagram Posts data."""
    engine = get_db_engine()
    if engine is None:
        return pd.DataFrame()
    
    query = """
    SELECT 
        post_id,
        caption,
        caption_clean,
        caption_word_count,
        caption_char_length,
        hashtags,
        mentions,
        owner_full_name,
        author,
        post_url,
        comments_count,
        likes_count,
        engagement_score,
        posted_at,
        post_age_days,
        sentiment_compound,
        sentiment_label,
        account_type
    FROM instagram_posts_cleaned
    ORDER BY posted_at DESC
    """
    
    try:
        df = pd.read_sql(query, engine)
        if 'posted_at' in df.columns:
            df['posted_at'] = pd.to_datetime(df['posted_at'])
        return df
    except Exception as e:
        st.warning(f"Could not load Instagram Posts: {e}")
        return pd.DataFrame()

# -----------------------------------------------------------
# Sidebar Filters
# -----------------------------------------------------------

st.sidebar.title("☕ Café Insights")
st.sidebar.markdown("---")

# Data refresh button
if st.sidebar.button("🔄 Refresh Data", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

# Load data
google_df = load_google_reviews()
instagram_df = load_instagram_posts()

# Connection status
if google_df.empty and instagram_df.empty:
    st.sidebar.error("⚠️ No data available. Please run the data pipeline first.")
else:
    st.sidebar.success("✅ Connected to database")

st.sidebar.markdown("---")
st.sidebar.subheader("Filters")

# Date range filter
date_filter_enabled = st.sidebar.checkbox("Filter by Date Range", value=False)
if date_filter_enabled:
    col1, col2 = st.sidebar.columns(2)
    
    # Get min/max dates from both datasets
    all_dates = []
    if not google_df.empty and 'published_at' in google_df.columns:
        all_dates.extend(google_df['published_at'].dropna().tolist())
    if not instagram_df.empty and 'posted_at' in instagram_df.columns:
        all_dates.extend(instagram_df['posted_at'].dropna().tolist())
    
    if all_dates:
        min_date = min(all_dates).date()
        max_date = max(all_dates).date()
        
        start_date = col1.date_input("Start", min_date, min_value=min_date, max_value=max_date)
        end_date = col2.date_input("End", max_date, min_value=min_date, max_value=max_date)
        
        # Apply date filter
        if not google_df.empty and 'published_at' in google_df.columns:
            google_df = google_df[
                (google_df['published_at'].dt.date >= start_date) &
                (google_df['published_at'].dt.date <= end_date)
            ]
        if not instagram_df.empty and 'posted_at' in instagram_df.columns:
            instagram_df = instagram_df[
                (instagram_df['posted_at'].dt.date >= start_date) &
                (instagram_df['posted_at'].dt.date <= end_date)
            ]

# Platform filter
platform_filter = st.sidebar.radio(
    "Platform",
    ["All", "Google Reviews", "Instagram Posts"],
    index=0
)

# Sentiment filter
sentiment_filter = st.sidebar.multiselect(
    "Sentiment",
    ["positive", "neutral", "negative"],
    default=["positive", "neutral", "negative"]
)

# Apply sentiment filter
if not google_df.empty and 'sentiment_label' in google_df.columns:
    google_df = google_df[google_df['sentiment_label'].isin(sentiment_filter)]
if not instagram_df.empty and 'sentiment_label' in instagram_df.columns:
    instagram_df = instagram_df[instagram_df['sentiment_label'].isin(sentiment_filter)]

# Place/Location filter (for Google Reviews)
if not google_df.empty and 'place_name' in google_df.columns:
    places = ["All"] + sorted(google_df['place_name'].dropna().unique().tolist())
    place_filter = st.sidebar.selectbox("Location (Google)", places)
    if place_filter != "All":
        google_df = google_df[google_df['place_name'] == place_filter]

st.sidebar.markdown("---")
st.sidebar.info(f"📊 **Data Summary**\n\n"
                f"Google Reviews: {len(google_df)}\n\n"
                f"Instagram Posts: {len(instagram_df)}")

# -----------------------------------------------------------
# Main Dashboard
# -----------------------------------------------------------

st.title("☕ Café Insights Dashboard")
st.markdown("### Comprehensive Analytics for Reviews & Social Media")

# Create tabs for different sections
tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "📊 Overview",
    "💭 Sentiment Analysis",
    "🏆 Competitive Analysis",
    "⭐ Google Reviews",
    "📸 Instagram Posts"
])

# -----------------------------------------------------------
# TAB 1: Overview / KPIs
# -----------------------------------------------------------

with tab1:
    st.header("Key Performance Indicators")
    
    # KPI Metrics
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        total_reviews = len(google_df)
        st.metric("Total Reviews", f"{total_reviews:,}")
    
    with col2:
        total_posts = len(instagram_df)
        st.metric("Total Posts", f"{total_posts:,}")
    
    with col3:
        if not google_df.empty and 'rating_normalized' in google_df.columns:
            avg_rating = google_df['rating_normalized'].mean()
            st.metric("Avg Rating", f"{avg_rating:.2f} ⭐")
        else:
            st.metric("Avg Rating", "N/A")
    
    with col4:
        if not instagram_df.empty and 'engagement_score' in instagram_df.columns:
            avg_engagement = instagram_df['engagement_score'].mean()
            st.metric("Avg Engagement", f"{avg_engagement:.0f}")
        else:
            st.metric("Avg Engagement", "N/A")
    
    st.markdown("---")
    
    # Overall Sentiment Distribution
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Overall Sentiment Distribution")
        
        # Combine sentiment from both sources
        sentiment_data = []
        if not google_df.empty and 'sentiment_label' in google_df.columns:
            for label in google_df['sentiment_label'].value_counts().items():
                sentiment_data.append({"Sentiment": label[0], "Count": label[1], "Source": "Google"})
        if not instagram_df.empty and 'sentiment_label' in instagram_df.columns:
            for label in instagram_df['sentiment_label'].value_counts().items():
                sentiment_data.append({"Sentiment": label[0], "Count": label[1], "Source": "Instagram"})
        
        if sentiment_data:
            sentiment_df = pd.DataFrame(sentiment_data)
            sentiment_summary = sentiment_df.groupby('Sentiment')['Count'].sum().reset_index()
            
            fig = px.pie(
                sentiment_summary,
                values='Count',
                names='Sentiment',
                color='Sentiment',
                color_discrete_map={
                    'positive': '#2ecc71',
                    'neutral': '#95a5a6',
                    'negative': '#e74c3c'
                },
                hole=0.4
            )
            fig.update_traces(textposition='inside', textinfo='percent+label')
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No sentiment data available")
    
    with col2:
        st.subheader("Recent Activity")
        
        # Activity over last 30 days
        if not google_df.empty and 'published_at' in google_df.columns:
            recent_reviews = google_df[google_df['review_age_days'] <= 30] if 'review_age_days' in google_df.columns else google_df
            st.metric("Reviews (Last 30 days)", len(recent_reviews))
        
        if not instagram_df.empty and 'posted_at' in instagram_df.columns:
            recent_posts = instagram_df[instagram_df['post_age_days'] <= 30] if 'post_age_days' in instagram_df.columns else instagram_df
            st.metric("Posts (Last 30 days)", len(recent_posts))
        
        # Platform breakdown
        st.markdown("#### Platform Breakdown")
        platform_data = pd.DataFrame({
            'Platform': ['Google Reviews', 'Instagram Posts'],
            'Count': [len(google_df), len(instagram_df)]
        })
        
        fig = px.bar(
            platform_data,
            x='Platform',
            y='Count',
            color='Platform',
            color_discrete_map={
                'Google Reviews': '#4285f4',
                'Instagram Posts': '#e1306c'
            }
        )
        fig.update_layout(showlegend=False, height=300)
        st.plotly_chart(fig, use_container_width=True)

# -----------------------------------------------------------
# TAB 2: Sentiment Analysis
# -----------------------------------------------------------

with tab2:
    st.header("Sentiment Analysis")
    
    if platform_filter in ["All", "Google Reviews"] and not google_df.empty:
        st.subheader("Google Reviews Sentiment")
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Sentiment distribution
            if 'sentiment_label' in google_df.columns:
                sentiment_counts = google_df['sentiment_label'].value_counts()
                fig = px.bar(
                    x=sentiment_counts.index,
                    y=sentiment_counts.values,
                    labels={'x': 'Sentiment', 'y': 'Count'},
                    color=sentiment_counts.index,
                    color_discrete_map={
                        'positive': '#2ecc71',
                        'neutral': '#95a5a6',
                        'negative': '#e74c3c'
                    }
                )
                fig.update_layout(showlegend=False, height=350)
                st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            # Sentiment score distribution
            if 'sentiment_compound' in google_df.columns:
                fig = px.histogram(
                    google_df,
                    x='sentiment_compound',
                    nbins=30,
                    labels={'sentiment_compound': 'Sentiment Score'},
                    title='Sentiment Score Distribution'
                )
                fig.update_layout(height=350)
                st.plotly_chart(fig, use_container_width=True)
        
        # Sentiment over time
        if 'published_at' in google_df.columns and 'sentiment_label' in google_df.columns:
            st.subheader("Sentiment Trends Over Time")
            
            google_df_time = google_df.copy()
            google_df_time['date'] = google_df_time['published_at'].dt.date
            sentiment_time = google_df_time.groupby(['date', 'sentiment_label']).size().reset_index(name='count')
            
            fig = px.line(
                sentiment_time,
                x='date',
                y='count',
                color='sentiment_label',
                labels={'date': 'Date', 'count': 'Number of Reviews'},
                color_discrete_map={
                    'positive': '#2ecc71',
                    'neutral': '#95a5a6',
                    'negative': '#e74c3c'
                }
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, use_container_width=True)
    
    if platform_filter in ["All", "Instagram Posts"] and not instagram_df.empty:
        st.markdown("---")
        st.subheader("Instagram Posts Sentiment")
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Sentiment distribution
            if 'sentiment_label' in instagram_df.columns:
                sentiment_counts = instagram_df['sentiment_label'].value_counts()
                fig = px.bar(
                    x=sentiment_counts.index,
                    y=sentiment_counts.values,
                    labels={'x': 'Sentiment', 'y': 'Count'},
                    color=sentiment_counts.index,
                    color_discrete_map={
                        'positive': '#2ecc71',
                        'neutral': '#95a5a6',
                        'negative': '#e74c3c'
                    }
                )
                fig.update_layout(showlegend=False, height=350)
                st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            # Engagement vs Sentiment
            if 'engagement_score' in instagram_df.columns and 'sentiment_label' in instagram_df.columns:
                avg_engagement = instagram_df.groupby('sentiment_label')['engagement_score'].mean().reset_index()
                fig = px.bar(
                    avg_engagement,
                    x='sentiment_label',
                    y='engagement_score',
                    labels={'sentiment_label': 'Sentiment', 'engagement_score': 'Avg Engagement'},
                    title='Average Engagement by Sentiment',
                    color='sentiment_label',
                    color_discrete_map={
                        'positive': '#2ecc71',
                        'neutral': '#95a5a6',
                        'negative': '#e74c3c'
                    }
                )
                fig.update_layout(showlegend=False, height=350)
                st.plotly_chart(fig, use_container_width=True)

# -----------------------------------------------------------
# TAB 3: Competitive Analysis
# -----------------------------------------------------------

with tab3:
    st.header("Competitive Analysis")
    
    if not google_df.empty and 'place_name' in google_df.columns:
        st.subheader("Google Reviews - By Location")
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Average rating by place
            if 'rating_normalized' in google_df.columns:
                avg_rating_by_place = google_df.groupby('place_name')['rating_normalized'].mean().sort_values(ascending=False).reset_index()
                
                fig = px.bar(
                    avg_rating_by_place,
                    x='place_name',
                    y='rating_normalized',
                    labels={'place_name': 'Location', 'rating_normalized': 'Average Rating'},
                    title='Average Rating by Location',
                    color='rating_normalized',
                    color_continuous_scale='RdYlGn'
                )
                fig.update_layout(height=400, xaxis_tickangle=-45)
                st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            # Review volume by place
            review_volume = google_df['place_name'].value_counts().reset_index()
            review_volume.columns = ['place_name', 'count']
            
            fig = px.bar(
                review_volume,
                x='place_name',
                y='count',
                labels={'place_name': 'Location', 'count': 'Number of Reviews'},
                title='Review Volume by Location',
                color='count',
                color_continuous_scale='Blues'
            )
            fig.update_layout(height=400, xaxis_tickangle=-45)
            st.plotly_chart(fig, use_container_width=True)
        
        # Sentiment comparison by place
        if 'sentiment_label' in google_df.columns:
            st.subheader("Sentiment Distribution by Location")
            
            sentiment_by_place = google_df.groupby(['place_name', 'sentiment_label']).size().reset_index(name='count')
            
            fig = px.bar(
                sentiment_by_place,
                x='place_name',
                y='count',
                color='sentiment_label',
                labels={'place_name': 'Location', 'count': 'Count'},
                color_discrete_map={
                    'positive': '#2ecc71',
                    'neutral': '#95a5a6',
                    'negative': '#e74c3c'
                },
                barmode='group'
            )
            fig.update_layout(height=400, xaxis_tickangle=-45)
            st.plotly_chart(fig, use_container_width=True)
    
    # if not instagram_df.empty:
    #     st.markdown("---")
    #     st.subheader("Instagram - By Account")
        
    #     col1, col2 = st.columns(2)
        
    #     with col1:
    #         # Top accounts by engagement
    #         if 'author' in instagram_df.columns and 'engagement_score' in instagram_df.columns:
    #             top_accounts = instagram_df.groupby('author')['engagement_score'].sum().sort_values(ascending=False).head(10).reset_index()
                
    #             fig = px.bar(
    #                 top_accounts,
    #                 x='author',
    #                 y='engagement_score',
    #                 labels={'author': 'Account', 'engagement_score': 'Total Engagement'},
    #                 title='Top 10 Accounts by Engagement',
    #                 color='engagement_score',
    #                 color_continuous_scale='Purples'
    #             )
    #             fig.update_layout(height=400, xaxis_tickangle=-45)
    #             st.plotly_chart(fig, use_container_width=True)
        
    #     with col2:
    #         # Post volume by account
    #         if 'author' in instagram_df.columns:
    #             post_volume = instagram_df['author'].value_counts().head(10).reset_index()
    #             post_volume.columns = ['author', 'count']
                
    #             fig = px.bar(
    #                 post_volume,
    #                 x='author',
    #                 y='count',
    #                 labels={'author': 'Account', 'count': 'Number of Posts'},
    #                 title='Top 10 Accounts by Post Volume',
    #                 color='count',
    #                 color_continuous_scale='Oranges'
    #             )
    #             fig.update_layout(height=400, xaxis_tickangle=-45)
    #             st.plotly_chart(fig, use_container_width=True)

# -----------------------------------------------------------
# TAB 4: Google Reviews Explorer
# -----------------------------------------------------------

with tab4:
    st.header("Google Reviews Explorer")
    
    if not google_df.empty:
        # Summary metrics
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.metric("Total Reviews", len(google_df))
        with col2:
            if 'rating_normalized' in google_df.columns:
                st.metric("Avg Rating", f"{google_df['rating_normalized'].mean():.2f}")
        with col3:
            if 'word_count' in google_df.columns:
                st.metric("Avg Words", f"{google_df['word_count'].mean():.0f}")
        with col4:
            if 'sentiment_label' in google_df.columns:
                positive_pct = (google_df['sentiment_label'] == 'positive').sum() / len(google_df) * 100
                st.metric("Positive %", f"{positive_pct:.1f}%")
        
        st.markdown("---")
        
        # Search and filters
        col1, col2, col3 = st.columns([2, 1, 1])
        
        with col1:
            search_term = st.text_input("🔍 Search reviews", "")
        with col2:
            if 'rating' in google_df.columns:
                rating_filter = st.multiselect(
                    "Rating",
                    options=sorted(google_df['rating'].dropna().unique()),
                    default=sorted(google_df['rating'].dropna().unique())
                )
        with col3:
            if 'length_bucket' in google_df.columns:
                length_filter = st.multiselect(
                    "Length",
                    options=google_df['length_bucket'].unique(),
                    default=google_df['length_bucket'].unique()
                )
        
        # Apply filters
        filtered_df = google_df.copy()
        
        if search_term:
            filtered_df = filtered_df[
                filtered_df['cleaned_text'].str.contains(search_term, case=False, na=False) |
                filtered_df['author_name'].str.contains(search_term, case=False, na=False)
            ]
        
        if 'rating' in filtered_df.columns and rating_filter:
            filtered_df = filtered_df[filtered_df['rating'].isin(rating_filter)]
        
        if 'length_bucket' in filtered_df.columns and length_filter:
            filtered_df = filtered_df[filtered_df['length_bucket'].isin(length_filter)]
        
        # Display data table
        st.subheader(f"Reviews ({len(filtered_df)} results)")
        
        # Select columns to display
        display_cols = ['author_name', 'rating', 'sentiment_label', 'cleaned_text', 'published_at', 'place_name']
        display_cols = [col for col in display_cols if col in filtered_df.columns]
        
        # Use Plotly table instead of st.dataframe
        display_df = filtered_df[display_cols].copy()
        # Format dates for display
        if 'published_at' in display_df.columns:
            display_df['published_at'] = display_df['published_at'].dt.strftime('%Y-%m-%d')
            
        display_dataframe(display_df, height=400)
        
        # Rating distribution
        if 'rating' in google_df.columns:
            st.subheader("Rating Distribution")
            rating_dist = google_df['rating'].value_counts().sort_index()
            
            # Convert to DataFrame for Plotly
            rating_df = pd.DataFrame({
                'Rating': rating_dist.index,
                'Count': rating_dist.values
            })
            
            fig = px.bar(
                rating_df,
                x='Rating',
                y='Count',
                labels={'Rating': 'Rating', 'Count': 'Count'},
                color='Rating',
                color_continuous_scale='RdYlGn'
            )
            fig.update_layout(height=300, showlegend=False)
            st.plotly_chart(fig, use_container_width=True)
    
    else:
        st.info("No Google Reviews data available. Please run the data pipeline first.")

# -----------------------------------------------------------
# TAB 5: Instagram Posts Explorer
# -----------------------------------------------------------

with tab5:
    st.header("Instagram Posts Explorer")
    
    if not instagram_df.empty:
        # Summary metrics
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.metric("Total Posts", len(instagram_df))
        with col2:
            if 'likes_count' in instagram_df.columns:
                st.metric("Total Likes", f"{instagram_df['likes_count'].sum():,}")
        with col3:
            if 'comments_count' in instagram_df.columns:
                st.metric("Total Comments", f"{instagram_df['comments_count'].sum():,}")
        with col4:
            if 'engagement_score' in instagram_df.columns:
                st.metric("Avg Engagement", f"{instagram_df['engagement_score'].mean():.0f}")
        
        st.markdown("---")
        
        # Search and filters
        col1, col2 = st.columns([2, 1])
        
        with col1:
            search_term = st.text_input("🔍 Search posts", "")
        with col2:
            sort_by = st.selectbox(
                "Sort by",
                ["Most Recent", "Most Likes", "Most Comments", "Most Engagement"]
            )
        
        # Apply search
        filtered_df = instagram_df.copy()
        
        if search_term:
            filtered_df = filtered_df[
                filtered_df['caption_clean'].str.contains(search_term, case=False, na=False) |
                filtered_df['hashtags'].str.contains(search_term, case=False, na=False)
            ]
        
        # Apply sorting
        if sort_by == "Most Recent" and 'posted_at' in filtered_df.columns:
            filtered_df = filtered_df.sort_values('posted_at', ascending=False)
        elif sort_by == "Most Likes" and 'likes_count' in filtered_df.columns:
            filtered_df = filtered_df.sort_values('likes_count', ascending=False)
        elif sort_by == "Most Comments" and 'comments_count' in filtered_df.columns:
            filtered_df = filtered_df.sort_values('comments_count', ascending=False)
        elif sort_by == "Most Engagement" and 'engagement_score' in filtered_df.columns:
            filtered_df = filtered_df.sort_values('engagement_score', ascending=False)
        
        # Display data table
        st.subheader(f"Posts ({len(filtered_df)} results)")
        
        display_cols = ['author', 'caption_clean', 'likes_count', 'comments_count', 'engagement_score', 'sentiment_label', 'posted_at']
        display_cols = [col for col in display_cols if col in filtered_df.columns]
        
        # Use Plotly table instead of st.dataframe
        display_df = filtered_df[display_cols].copy()
        # Format dates for display
        if 'posted_at' in display_df.columns:
            display_df['posted_at'] = display_df['posted_at'].dt.strftime('%Y-%m-%d')
            
        display_dataframe(display_df, height=400)
        
        # Top hashtags
        if 'hashtags' in instagram_df.columns:
            st.subheader("Top Hashtags")
            
            all_hashtags = []
            for hashtags in instagram_df['hashtags'].dropna():
                if hashtags:
                    all_hashtags.extend(hashtags.split())
            
            if all_hashtags:
                hashtag_counts = pd.Series(all_hashtags).value_counts().head(15)
                
                # Convert to DataFrame for Plotly
                hashtag_df = pd.DataFrame({
                    'Hashtag': hashtag_counts.index,
                    'Count': hashtag_counts.values
                })
                
                fig = px.bar(
                    hashtag_df,
                    x='Count',
                    y='Hashtag',
                    orientation='h',
                    labels={'Count': 'Count', 'Hashtag': 'Hashtag'},
                    color='Count',
                    color_continuous_scale='Viridis'
                )
                fig.update_layout(height=400, showlegend=False)
                st.plotly_chart(fig, use_container_width=True)
        
        # Engagement over time
        if 'posted_at' in instagram_df.columns and 'engagement_score' in instagram_df.columns:
            st.subheader("Engagement Over Time")
            
            instagram_df_time = instagram_df.copy()
            instagram_df_time['date'] = instagram_df_time['posted_at'].dt.date
            engagement_time = instagram_df_time.groupby('date')['engagement_score'].sum().reset_index()
            
            fig = px.line(
                engagement_time,
                x='date',
                y='engagement_score',
                labels={'date': 'Date', 'engagement_score': 'Total Engagement'}
            )
            fig.update_layout(height=300)
            st.plotly_chart(fig, use_container_width=True)
    
    else:
        st.info("No Instagram Posts data available. Please run the data pipeline first.")

