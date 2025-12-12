import os
import time
import logging
from datetime import datetime
from typing import Optional
from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import redis
import uvicorn

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration from environment variables
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', '6379'))
API_PORT = int(os.getenv('API_PORT', '8080'))

# Initialize FastAPI app
app = FastAPI(
    title="Breaking News API",
    description="Real-time breaking news notification service",
    version="1.0.0"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Redis client (initialized on startup)
redis_client: Optional[redis.Redis] = None


@app.on_event("startup")
async def startup_event():
    """Initialize Redis connection on startup."""
    global redis_client
    logger.info(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT}")
    redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True
    )
    # Test connection
    redis_client.ping()
    logger.info("Connected to Redis successfully")


@app.on_event("shutdown")
async def shutdown_event():
    """Close Redis connection on shutdown."""
    global redis_client
    if redis_client:
        redis_client.close()
        logger.info("Redis connection closed")


@app.get("/")
async def root():
    """Root endpoint with API information."""
    return {
        "service": "Breaking News API",
        "version": "1.0.0",
        "endpoints": {
            "GET /breaking-news": "Get active breaking news",
            "GET /breaking-news/{news_id}": "Get specific breaking news item",
            "GET /stats": "Get service statistics",
            "GET /health": "Health check"
        }
    }


@app.get("/health")
async def health_check():
    """Health check endpoint."""
    try:
        redis_client.ping()
        return {
            "status": "healthy",
            "redis": "connected",
            "timestamp": datetime.utcnow().isoformat()
        }
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Service unhealthy: {str(e)}")


@app.get("/stats")
async def get_stats():
    """Get service statistics."""
    try:
        active_count = redis_client.zcard("breaking_news")
        
        # Get oldest and newest entries
        oldest = redis_client.zrange("breaking_news", 0, 0, withscores=True)
        newest = redis_client.zrange("breaking_news", -1, -1, withscores=True)
        
        oldest_time = datetime.fromtimestamp(oldest[0][1]).isoformat() if oldest else None
        newest_time = datetime.fromtimestamp(newest[0][1]).isoformat() if newest else None
        
        return {
            "active_breaking_news": active_count,
            "oldest_entry": oldest_time,
            "newest_entry": newest_time,
            "timestamp": datetime.utcnow().isoformat()
        }
    except Exception as e:
        logger.error(f"Error getting stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/breaking-news")
async def get_breaking_news(
    limit: int = Query(default=50, ge=1, le=500, description="Maximum number of items to return"),
    since: Optional[float] = Query(default=None, description="Unix timestamp to filter news after this time"),
    offset: int = Query(default=0, ge=0, description="Number of items to skip for pagination")
):
    """
    Get currently active breaking news.
    
    - **limit**: Maximum number of items to return (default: 50, max: 500)
    - **since**: Only return news classified after this Unix timestamp
    - **offset**: Number of items to skip (for pagination)
    
    Returns news items sorted by classification time (newest first).
    """
    try:
        # Get news IDs from sorted set (newest first)
        if since:
            # Filter by timestamp
            news_ids = redis_client.zrangebyscore(
                "breaking_news",
                min=since,
                max='+inf',
                start=offset,
                num=limit
            )
            # Reverse for newest first
            news_ids = list(reversed(news_ids))
        else:
            # Get all with pagination (newest first)
            news_ids = redis_client.zrevrange(
                "breaking_news",
                start=offset,
                end=offset + limit - 1
            )
        
        if not news_ids:
            return {
                "count": 0,
                "total_active": redis_client.zcard("breaking_news"),
                "items": [],
                "timestamp": datetime.utcnow().isoformat()
            }
        
        # Fetch full news data for each ID
        items = []
        for news_id in news_ids:
            news_key = f"news:{news_id}"
            news_data = redis_client.hgetall(news_key)
            
            if news_data:
                items.append(news_data)
        
        return {
            "count": len(items),
            "total_active": redis_client.zcard("breaking_news"),
            "offset": offset,
            "limit": limit,
            "items": items,
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Error fetching breaking news: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/breaking-news/{news_id}")
async def get_breaking_news_item(news_id: str):
    """
    Get a specific breaking news item by ID.
    
    - **news_id**: The unique identifier of the news item
    """
    try:
        news_key = f"news:{news_id}"
        news_data = redis_client.hgetall(news_key)
        
        if not news_data:
            raise HTTPException(status_code=404, detail=f"News item {news_id} not found")
        
        # Get score (timestamp) from sorted set
        score = redis_client.zscore("breaking_news", news_id)
        if score:
            news_data['active_since'] = datetime.fromtimestamp(score).isoformat()
        
        return news_data
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error fetching news item {news_id}: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/breaking-news/search/{keyword}")
async def search_breaking_news(
    keyword: str,
    limit: int = Query(default=50, ge=1, le=500)
):
    """
    Search breaking news by keyword in title.
    
    - **keyword**: Search term to look for in titles
    - **limit**: Maximum number of items to return
    """
    try:
        # Get all active news IDs
        all_ids = redis_client.zrevrange("breaking_news", 0, -1)
        
        # Search through news items
        matching_items = []
        keyword_lower = keyword.lower()
        
        for news_id in all_ids:
            if len(matching_items) >= limit:
                break
                
            news_key = f"news:{news_id}"
            news_data = redis_client.hgetall(news_key)
            
            if news_data and keyword_lower in news_data.get('title', '').lower():
                matching_items.append(news_data)
        
        return {
            "count": len(matching_items),
            "keyword": keyword,
            "items": matching_items,
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Error searching breaking news: {e}")
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    logger.info("=" * 50)
    logger.info("BREAKING NEWS API SERVICE STARTING")
    logger.info("=" * 50)
    logger.info(f"Redis: {REDIS_HOST}:{REDIS_PORT}")
    logger.info(f"API Port: {API_PORT}")
    
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=API_PORT,
        log_level="info"
    )
