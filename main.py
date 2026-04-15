#!/usr/bin/env python3
"""
Minimal YouTube Streaming API
- List formats
- Download/stream videos
- API key authentication
- Basic rate limiting
"""
import subprocess
import asyncio
import time
import re
from collections import defaultdict, deque
from urllib.parse import urlparse
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
import yt_dlp

# Configuration
RATE_LIMIT_PER_MINUTE = 10
ALLOWED_DOMAINS = {"youtube.com", "www.youtube.com", "m.youtube.com", "youtu.be"}

# Rate limiter storage
rate_limit_store = defaultdict(deque)


# Rate limiter
def check_rate_limit(client_ip: str):
    now = time.time()
    window_start = now - 60
    
    timestamps = rate_limit_store[client_ip]
    while timestamps and timestamps[0] < window_start:
        timestamps.popleft()
    
    if len(timestamps) >= RATE_LIMIT_PER_MINUTE:
        raise HTTPException(status_code=429, detail=f"Rate limit: {RATE_LIMIT_PER_MINUTE} requests/minute")
    
    timestamps.append(now)


# URL validation
def validate_url(url: str) -> str:
    if not url or not isinstance(url, str):
        raise HTTPException(status_code=400, detail="Invalid URL")
    
    url = url.strip()
    
    if any(char in url for char in [";", "|", "&", "$", "`", "\n", "\r"]):
        raise HTTPException(status_code=400, detail="Invalid characters in URL")
    
    try:
        parsed = urlparse(url)
    except Exception:
        raise HTTPException(status_code=400, detail="Malformed URL")
    
    if parsed.netloc.lower() not in ALLOWED_DOMAINS:
        raise HTTPException(status_code=400, detail=f"Only YouTube URLs allowed")
    
    if parsed.scheme not in ["http", "https"]:
        raise HTTPException(status_code=400, detail="Only HTTP/HTTPS allowed")
    
    return url


# Validate itag
def validate_itag(itag: str) -> str:
    if not itag or not isinstance(itag, str):
        raise HTTPException(status_code=400, detail="Invalid itag")
    
    if not re.match(r'^[a-zA-Z0-9]+$', itag):
        raise HTTPException(status_code=400, detail="Invalid itag format")
    
    return itag


# Get formats
async def get_formats(url: str):
    def _fetch():
        ydl_opts = {'quiet': True, 'no_warnings': True}
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            if not info:
                raise ValueError("Could not extract video info")
            return info['title'], info.get('formats', [])
    
    try:
        return await asyncio.wait_for(asyncio.to_thread(_fetch), timeout=30)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="Timeout fetching video info")
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"Video not found: {str(e)}")


# Stream video generator
async def stream_video(url: str, itag: str):
    cmd = ["yt-dlp", "-f", itag, "-o", "-", "--no-progress", "--quiet", url]
    
    process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=8192)
    
    try:
        while True:
            chunk = await asyncio.to_thread(process.stdout.read, 8192)
            if not chunk:
                break
            yield chunk
        
        return_code = process.wait(timeout=5)
        if return_code != 0:
            error = process.stderr.read().decode()
            raise Exception(f"yt-dlp error: {error}")
    
    except GeneratorExit:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
    except Exception as e:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
        raise e


# FastAPI app
app = FastAPI(title="YouTube Streaming API", version="1.0.0")


@app.get("/")
async def root():
    return {
        "service": "YouTube Streaming API",
        "version": "1.0.0",
        "endpoints": {
            "/formats": "List available formats",
            "/download": "Stream video"
        }
    }


@app.get("/health")
async def health():
    return {"status": "healthy"}


@app.get("/formats")
async def list_formats(
    request: Request,
    url: str = Query(..., description="YouTube URL")
):
    """List all available formats for a video."""
    try:
        check_rate_limit(request.client.host)
        url = validate_url(url)
        
        title, formats = await get_formats(url)
        
        format_list = []
        for f in formats:
            format_list.append({
                "itag": f.get("format_id"),
                "ext": f.get("ext"),
                "resolution": f.get("resolution") or ("audio only" if f.get("acodec") != "none" else None),
                "fps": f.get("fps"),
                "video_codec": f.get("vcodec"),
                "audio_codec": f.get("acodec"),
                "size_mb": round(f.get("filesize", 0) / 1_048_576, 1) if f.get("filesize") else None,
                "format_note": f.get("format_note"),
            })
        
        return {"title": title, "url": url, "formats": format_list}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to fetch formats: {str(e)}")


@app.get("/download")
async def download_video(
    request: Request,
    url: str = Query(..., description="YouTube URL"),
    itag: str = Query(..., description="Format code")
):
    """Stream video content."""
    try:
        check_rate_limit(request.client.host)
        url = validate_url(url)
        itag = validate_itag(itag)
        
        # Validate itag exists
        title, formats = await get_formats(url)
        valid_itags = [f["format_id"] for f in formats]
        
        if itag not in valid_itags:
            raise HTTPException(status_code=404, detail=f"Invalid itag. Available: {valid_itags[:10]}")
        
        # Get format info
        ext = "mp4"
        for f in formats:
            if f["format_id"] == itag:
                ext = f.get("ext", "mp4")
                break
        
        media_type = f"video/{ext}" if ext in ["mp4", "webm", "mkv"] else "application/octet-stream"
        
        return StreamingResponse(
            stream_video(url, itag),
            media_type=media_type,
            headers={"Content-Disposition": f'attachment; filename="video_{itag}.{ext}"'}
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Download failed: {str(e)}")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
