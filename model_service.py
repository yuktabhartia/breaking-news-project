"""
Model Service - Run this directly on your Mac (not in Docker)
This allows the ML model to use your Mac's full RAM instead of Docker's limited memory.

Usage:
    pip install fastapi uvicorn transformers torch
    python model_service.py
"""

import logging
from fastapi import FastAPI
from pydantic import BaseModel
from transformers import pipeline
import uvicorn

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

app = FastAPI(title="Breaking News Classifier Model Service")

# Global classifier - loaded once at startup
classifier = None


class ClassifyRequest(BaseModel):
    text: str


class ClassifyResponse(BaseModel):
    is_breaking: bool
    confidence: float


@app.on_event("startup")
async def load_model():
    """Load the ML model at startup."""
    global classifier
    logger.info("Loading classification model (this may take a minute)...")
    
    classifier = pipeline(
        "zero-shot-classification",
        model="typeform/distilbert-base-uncased-mnli",
        device=-1  # CPU
    )
    
    logger.info("Model loaded successfully!")


@app.get("/health")
async def health():
    """Health check endpoint."""
    return {"status": "healthy", "model_loaded": classifier is not None}


@app.post("/classify", response_model=ClassifyResponse)
async def classify(request: ClassifyRequest):
    """Classify text as breaking news or not."""
    if not classifier:
        return ClassifyResponse(is_breaking=False, confidence=0.0)
    
    result = classifier(
        request.text,
        candidate_labels=["breaking news", "regular news"],
        multi_label=False
    )
    
    breaking_idx = result['labels'].index("breaking news")
    confidence = result['scores'][breaking_idx]
    
    return ClassifyResponse(
        is_breaking=confidence > 0.8,
        confidence=confidence
    )


if __name__ == "__main__":
    logger.info("Starting Model Service on http://localhost:8000")
    uvicorn.run(app, host="0.0.0.0", port=8000)
