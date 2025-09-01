from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
from typing import Dict, Any
import asyncio

from config import settings
from services.monitoring import monitoring_service

app = FastAPI(
    title="Hedging Bot Health API",
    description="Health check and monitoring endpoints for the hedging bot",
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

@app.get("/")
async def root():
    """Root endpoint."""
    return {"message": "Hedging Bot Health API", "status": "running"}

@app.get("/health")
async def health_check():
    """Comprehensive health check endpoint."""
    try:
        # Run health checks
        health_checks = await monitoring_service.run_health_checks()
        overall_health = monitoring_service.get_overall_health()
        
        # Get metrics summary
        metrics_summary = monitoring_service.get_metrics_summary()
        
        response = {
            "status": overall_health.value,
            "timestamp": monitoring_service.get_health_summary()["timestamp"],
            "components": {},
            "metrics": metrics_summary
        }
        
        # Add component details
        for check_name, check in health_checks.items():
            response["components"][check_name] = {
                "status": check.status.value,
                "response_time_ms": check.response_time_ms,
                "error_message": check.error_message
            }
        
        # Return appropriate HTTP status
        if overall_health.value == "unhealthy":
            return JSONResponse(
                status_code=503,
                content=response
            )
        elif overall_health.value == "degraded":
            return JSONResponse(
                status_code=200,
                content=response
            )
        else:
            return response
            
    except Exception as e:
        return JSONResponse(
            status_code=500,
            content={
                "status": "error",
                "error": str(e),
                "timestamp": monitoring_service.get_health_summary()["timestamp"]
            }
        )

@app.get("/health/simple")
async def simple_health_check():
    """Simple health check for load balancers."""
    try:
        overall_health = monitoring_service.get_overall_health()
        return {"status": "healthy" if overall_health.value == "healthy" else "unhealthy"}
    except Exception:
        return {"status": "unhealthy"}

@app.get("/metrics")
async def get_metrics():
    """Get current metrics summary."""
    try:
        return monitoring_service.get_metrics_summary()
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/alerts")
async def get_alerts(limit: int = 10):
    """Get recent alerts."""
    try:
        recent_alerts = monitoring_service.alerts[-limit:] if monitoring_service.alerts else []
        return {
            "alerts": [
                {
                    "level": alert.level.value,
                    "title": alert.title,
                    "message": alert.message,
                    "timestamp": alert.timestamp.isoformat(),
                    "user_id": alert.user_id,
                    "metadata": alert.metadata
                }
                for alert in recent_alerts
            ],
            "total_alerts": len(monitoring_service.alerts)
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/status")
async def get_status():
    """Get comprehensive system status."""
    try:
        health_summary = monitoring_service.get_health_summary()
        metrics_summary = monitoring_service.get_metrics_summary()
        
        return {
            "health": health_summary,
            "metrics": metrics_summary,
            "environment": settings.environment,
            "real_trading_enabled": settings.enable_real_trading,
            "ml_predictions_enabled": settings.enable_ml_predictions
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/alerts/test")
async def test_alert():
    """Test alert endpoint."""
    try:
        await monitoring_service.create_alert(
            level=monitoring_service.AlertLevel.INFO,
            title="Test Alert",
            message="This is a test alert from the health API",
            metadata={"source": "health_api_test"}
        )
        return {"message": "Test alert sent successfully"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

def start_health_server():
    """Start the health check server."""
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=settings.monitoring.health_check_port,
        log_level="info"
    )

if __name__ == "__main__":
    start_health_server()
