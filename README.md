# Rippl Research API

A FastAPI application that fetches social media profiles and generates comprehensive creator intelligence and recommendations.

## Features

### 1. Basic Profile Research (`/research`)
- Fetches Instagram, YouTube, LinkedIn profiles
- Generates music, movie, podcast, places recommendations
- Returns structured data for Rippl app consumption

### 2. Creator Intelligence (`/creator-intelligence`) ✨ NEW
- Comprehensive creator profiling with audience insights
- Separates **public facts** from **intelligent inferences**
- Provides detailed commerce recommendations and conversion analysis
- Similar to detailed creator analysis for @prags_fit example

## API Endpoints

### GET `/research`
**Parameters:**
- `platform`: instagram | youtube | linkedin  
- `username`: social media username

**Response:** Profile data with recommendations (music, movies, places, etc.)

### GET `/creator-intelligence` 
**Parameters:**
- `platform`: instagram | youtube | linkedin
- `username`: social media username

**Response:** Comprehensive creator intelligence report including:

#### Public Profile Section
- Name, followers, bio, profile picture
- Clearly labeled as factual data

#### Creator Classification  
- Primary category (fitness_runner, lifestyle_fashion, etc.)
- Content themes and brand mentions
- Confidence levels

#### Audience Intelligence (Inferences)
- Age demographics and gender skew
- Geographic distribution
- Audience mindset and purchase intent
- **Clearly marked as inferences, not analytics**

#### Shopping Intelligence
- Recommended product categories
- Optimal price bands for audience
- Brand fit analysis

#### Content Intelligence
- What audience likely watches (YouTube, Netflix)
- Listening preferences (Spotify playlists, podcasts)
- Reading recommendations

#### Commerce Intelligence
- Conversion potential assessment
- Content-to-commerce strategies
- Storefront recommendations

## Creator Categories

The system classifies creators into these categories:

1. **fitness_runner** - Marathon coaches, running enthusiasts
2. **lifestyle_fashion** - Fashion bloggers, style influencers  
3. **bollywood_entertainment** - Actors, dancers, entertainment
4. **comedy_creator** - Stand-up comedians, comedy content
5. **design_creative** - Designers, creative professionals
6. **entrepreneur** - Startup founders, business content
7. **grooming_lifestyle** - Men's grooming, lifestyle
8. **general** - Mixed content creators

## Example Creator Intelligence Output

For a fitness runner with 4K followers:

```json
{
  "intelligence": {
    "public_profile": {
      "name": "Pragati Gupta",
      "followers": 4500,
      "bio": "ACSM Certified Marathon Coach • Runner"
    },
    "creator_classification": {
      "primary_category": "fitness_runner",
      "confidence": "high"
    },
    "audience_intelligence": {
      "age_range": "22-35 core, with spillover 18-21 beginners and 35-40 recreational runners",
      "gender_skew": "55-70% women - performance fitness attracts both genders", 
      "purchase_intent": "high",
      "note": "This section contains inferences based on content analysis"
    },
    "shopping_intelligence": {
      "recommended_categories": [
        {
          "category": "Race Day Essentials",
          "products": [
            {"name": "Running Shoes", "price_range": "₹2,500-6,000"},
            {"name": "Hydration Belt", "price_range": "₹299-999"}
          ]
        }
      ]
    },
    "commerce_intelligence": {
      "conversion_potential": "modest reach, solid conversion quality",
      "content_to_commerce_loops": [
        "My race-day essentials",
        "What I actually use on long runs"
      ]
    }
  }
}
```

## Running the Application

1. **Start the FastAPI server:**
   ```bash
   cd rippl-research-api
   uvicorn main:app --host 0.0.0.0 --port 8888
   ```

2. **Start ngrok tunnel:**
   ```bash
   ngrok http 8888
   ```

3. **Test endpoints:**
   ```bash
   # Basic research
   curl "http://localhost:8888/research?platform=instagram&username=maliniagarwal"
   
   # Creator intelligence
   curl "http://localhost:8888/creator-intelligence?platform=instagram&username=maliniagarwal"
   ```

## Key Features of Creator Intelligence

### 🎯 **Precision Over Guesswork**
- Separates confirmed facts from intelligent inferences
- Provides confidence levels for different analysis aspects
- Avoids making wild assumptions about private data

### 🛍️ **Commerce-Ready Insights**  
- Realistic price bands for Indian audiences
- Conversion potential based on niche and following
- Practical content-to-commerce strategies

### 🎭 **Persona-Driven Recommendations**
- Tailored suggestions based on creator category
- Audience mindset analysis for better targeting
- Cultural context for Indian creator landscape

### 📊 **Actionable Intelligence**
- Clear recommendation categories
- Storefront strategy guidance  
- Content loop suggestions for natural product integration

## Integration with Existing Rippl App

The creator intelligence endpoint provides enhanced data that can be used to:

1. **Improve recommendation accuracy** - Better persona matching
2. **Commerce integration** - Realistic product suggestions with pricing
3. **Audience insights** - Help brands understand creator fit
4. **Content strategy** - Suggest content that naturally leads to purchases

The response format is compatible with existing Rippl data structures while adding the new intelligence layer.
## Background Workers

The creator-intelligence pipeline is now available as a four-stage Celery chain (ingest → enrich → AI → assemble). This lets you process large batch lists without touching the FastAPI surface.

1. **Start Redis (default localhost:6379)**
   ```bash
   brew services start redis  # or docker run -p 6379:6379 redis
   ```
2. **Run the worker**
   ```bash
   cd rippl-research-api
   celery -A celery_app worker -l info
   ```
3. **Enqueue a profile**
   ```python
   from worker_tasks import enqueue_profile

   job = enqueue_profile("instagram", "virat.kohli")
   print("Task ID:", job.id)
   print("Status:", job.get(timeout=120))
   ```

Each stage can be monitored independently in the Celery logs, and the final result mirrors the synchronous `/creator-intelligence` response.
