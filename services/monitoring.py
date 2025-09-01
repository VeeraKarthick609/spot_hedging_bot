import asyncio
import logging
import time
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass
from enum import Enum
import json
import structlog
from prometheus_client import Counter, Gauge, Histogram, start_http_server
import sentry_sdk
from sentry_sdk.integrations.asyncio import AsyncioIntegration
from sentry_sdk.integrations.logging import LoggingIntegration

from config import settings
from database import db_manager
from services.data_fetcher import data_fetcher_instance
from services.execution_engine import execution_engine

log = structlog.get_logger()

class AlertLevel(Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"

@dataclass
class Alert:
    """Alert message with metadata."""
    level: AlertLevel
    title: str
    message: str
    timestamp: datetime
    user_id: Optional[int] = None
    metadata: Optional[Dict[str, Any]] = None

class HealthStatus(Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"

@dataclass
class HealthCheck:
    """Health check result."""
    name: str
    status: HealthStatus
    response_time_ms: float
    error_message: Optional[str] = None
    timestamp: datetime = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now(timezone.utc)

class MonitoringService:
    """Production monitoring and alerting service."""
    
    def __init__(self):
        self.alerts: List[Alert] = []
        self.health_checks: Dict[str, HealthCheck] = {}
        self.metrics = self._initialize_metrics()
        self._setup_sentry()
        self._setup_prometheus()
    
    def _setup_sentry(self):
        """Initialize Sentry for error tracking."""
        if settings.monitoring.sentry_dsn:
            sentry_sdk.init(
                dsn=settings.monitoring.sentry_dsn,
                environment=settings.environment,
                integrations=[
                    AsyncioIntegration(),
                    LoggingIntegration(level=logging.INFO, event_level=logging.ERROR)
                ],
                traces_sample_rate=0.1,
                profiles_sample_rate=0.1
            )
            log.info("Sentry initialized for error tracking")
    
    def _setup_prometheus(self):
        """Initialize Prometheus metrics server."""
        try:
            start_http_server(settings.monitoring.metrics_port)
            log.info(f"Prometheus metrics server started on port {settings.monitoring.metrics_port}")
        except Exception as e:
            log.error(f"Failed to start Prometheus server: {e}")
    
    def _initialize_metrics(self) -> Dict[str, Any]:
        """Initialize Prometheus metrics."""
        return {
            'orders_total': Counter('hedging_bot_orders_total', 'Total orders executed', ['exchange', 'side', 'status']),
            'orders_value': Counter('hedging_bot_orders_value_usd', 'Total order value in USD', ['exchange', 'side']),
            'risk_checks_total': Counter('hedging_bot_risk_checks_total', 'Total risk checks performed', ['result']),
            'alerts_total': Counter('hedging_bot_alerts_total', 'Total alerts generated', ['level']),
            'active_users': Gauge('hedging_bot_active_users', 'Number of active users'),
            'active_positions': Gauge('hedging_bot_active_positions', 'Number of active positions'),
            'portfolio_value': Gauge('hedging_bot_portfolio_value_usd', 'Total portfolio value in USD'),
            'api_response_time': Histogram('hedging_bot_api_response_time_seconds', 'API response time', ['exchange', 'endpoint']),
            'risk_metrics': Gauge('hedging_bot_risk_metrics', 'Risk metrics', ['metric', 'user_id']),
            'daily_pnl': Gauge('hedging_bot_daily_pnl_usd', 'Daily P&L in USD', ['user_id']),
            'error_rate': Counter('hedging_bot_errors_total', 'Total errors', ['type', 'component'])
        }
    
    async def run_health_checks(self) -> Dict[str, HealthCheck]:
        """Run comprehensive health checks."""
        checks = {}
        
        # Database health check
        checks['database'] = await self._check_database_health()
        
        # Exchange connectivity checks
        checks['bybit'] = await self._check_exchange_health('bybit')
        checks['deribit'] = await self._check_exchange_health('deribit')
        
        # Risk engine health check
        checks['risk_engine'] = await self._check_risk_engine_health()
        
        # Execution engine health check
        checks['execution_engine'] = await self._check_execution_engine_health()
        
        # Data fetcher health check
        checks['data_fetcher'] = await self._check_data_fetcher_health()
        
        self.health_checks = checks
        return checks
    
    async def _check_database_health(self) -> HealthCheck:
        """Check database connectivity and performance."""
        start_time = time.time()
        try:
            # Test database connection
            with db_manager.get_session() as session:
                session.execute("SELECT 1")
            
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name="database",
                status=HealthStatus.HEALTHY,
                response_time_ms=response_time
            )
        except Exception as e:
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name="database",
                status=HealthStatus.UNHEALTHY,
                response_time_ms=response_time,
                error_message=str(e)
            )
    
    async def _check_exchange_health(self, exchange_name: str) -> HealthCheck:
        """Check exchange API connectivity."""
        start_time = time.time()
        try:
            if exchange_name in execution_engine.exchanges:
                exchange = execution_engine.exchanges[exchange_name]
                await exchange.fetch_ticker('BTC/USDT')
                response_time = (time.time() - start_time) * 1000
                return HealthCheck(
                    name=exchange_name,
                    status=HealthStatus.HEALTHY,
                    response_time_ms=response_time
                )
            else:
                return HealthCheck(
                    name=exchange_name,
                    status=HealthStatus.DEGRADED,
                    response_time_ms=0,
                    error_message="Exchange not configured"
                )
        except Exception as e:
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name=exchange_name,
                status=HealthStatus.UNHEALTHY,
                response_time_ms=response_time,
                error_message=str(e)
            )
    
    async def _check_risk_engine_health(self) -> HealthCheck:
        """Check risk engine functionality."""
        start_time = time.time()
        try:
            # Test basic risk calculation
            from core.risk_engine import risk_engine_instance
            test_calculation = risk_engine_instance.calculate_perp_hedge(1000, 50000, 1.0)
            
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name="risk_engine",
                status=HealthStatus.HEALTHY,
                response_time_ms=response_time
            )
        except Exception as e:
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name="risk_engine",
                status=HealthStatus.UNHEALTHY,
                response_time_ms=response_time,
                error_message=str(e)
            )
    
    async def _check_execution_engine_health(self) -> HealthCheck:
        """Check execution engine functionality."""
        start_time = time.time()
        try:
            # Test venue selection
            if execution_engine.exchanges:
                await execution_engine.get_best_execution_venue('BTC/USDT:USDT', 0.1, 'sell')
                response_time = (time.time() - start_time) * 1000
                return HealthCheck(
                    name="execution_engine",
                    status=HealthStatus.HEALTHY,
                    response_time_ms=response_time
                )
            else:
                return HealthCheck(
                    name="execution_engine",
                    status=HealthStatus.DEGRADED,
                    response_time_ms=0,
                    error_message="No exchanges configured"
                )
        except Exception as e:
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name="execution_engine",
                status=HealthStatus.UNHEALTHY,
                response_time_ms=response_time,
                error_message=str(e)
            )
    
    async def _check_data_fetcher_health(self) -> HealthCheck:
        """Check data fetcher functionality."""
        start_time = time.time()
        try:
            price = await data_fetcher_instance.get_price('bybit', 'BTC/USDT')
            if price is None:
                raise ValueError("Failed to fetch price")
            
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name="data_fetcher",
                status=HealthStatus.HEALTHY,
                response_time_ms=response_time
            )
        except Exception as e:
            response_time = (time.time() - start_time) * 1000
            return HealthCheck(
                name="data_fetcher",
                status=HealthStatus.UNHEALTHY,
                response_time_ms=response_time,
                error_message=str(e)
            )
    
    def get_overall_health(self) -> HealthStatus:
        """Get overall system health status."""
        if not self.health_checks:
            return HealthStatus.UNHEALTHY
        
        unhealthy_count = sum(1 for check in self.health_checks.values() if check.status == HealthStatus.UNHEALTHY)
        degraded_count = sum(1 for check in self.health_checks.values() if check.status == HealthStatus.DEGRADED)
        
        if unhealthy_count > 0:
            return HealthStatus.UNHEALTHY
        elif degraded_count > 0:
            return HealthStatus.DEGRADED
        else:
            return HealthStatus.HEALTHY
    
    async def create_alert(self, level: AlertLevel, title: str, message: str, 
                          user_id: Optional[int] = None, metadata: Optional[Dict[str, Any]] = None):
        """Create and send an alert."""
        alert = Alert(
            level=level,
            title=title,
            message=message,
            timestamp=datetime.now(timezone.utc),
            user_id=user_id,
            metadata=metadata
        )
        
        self.alerts.append(alert)
        self.metrics['alerts_total'].labels(level=level.value).inc()
        
        # Log the alert
        log_alert = log.bind(
            alert_level=level.value,
            alert_title=title,
            user_id=user_id,
            metadata=metadata
        )
        
        if level == AlertLevel.CRITICAL:
            log_alert.error("Critical alert", message=message)
        elif level == AlertLevel.ERROR:
            log_alert.error("Error alert", message=message)
        elif level == AlertLevel.WARNING:
            log_alert.warning("Warning alert", message=message)
        else:
            log_alert.info("Info alert", message=message)
        
        # Send to admin if configured
        if settings.monitoring.telegram_admin_chat_id:
            await self._send_admin_alert(alert)
        
        # Send to Sentry for critical errors
        if level in [AlertLevel.ERROR, AlertLevel.CRITICAL]:
            sentry_sdk.capture_message(
                f"{title}: {message}",
                level="error" if level == AlertLevel.ERROR else "fatal"
            )
    
    async def _send_admin_alert(self, alert: Alert):
        """Send alert to admin via Telegram."""
        try:
            from telegram import Bot
            bot = Bot(token=settings.telegram_token)
            
            emoji_map = {
                AlertLevel.INFO: "ℹ️",
                AlertLevel.WARNING: "⚠️",
                AlertLevel.ERROR: "❌",
                AlertLevel.CRITICAL: "🚨"
            }
            
            message = (
                f"{emoji_map[alert.level]} **{alert.title}**\n\n"
                f"{alert.message}\n\n"
                f"**Timestamp:** {alert.timestamp.strftime('%Y-%m-%d %H:%M:%S UTC')}\n"
                f"**Level:** {alert.level.value.upper()}"
            )
            
            if alert.user_id:
                message += f"\n**User ID:** {alert.user_id}"
            
            await bot.send_message(
                chat_id=settings.monitoring.telegram_admin_chat_id,
                text=message,
                parse_mode='Markdown'
            )
        except Exception as e:
            log.error(f"Failed to send admin alert: {e}")
    
    def record_order_metrics(self, exchange: str, side: str, status: str, value_usd: float = 0):
        """Record order execution metrics."""
        self.metrics['orders_total'].labels(exchange=exchange, side=side, status=status).inc()
        if value_usd > 0:
            self.metrics['orders_value'].labels(exchange=exchange, side=side).inc(value_usd)
    
    def record_risk_check(self, result: str):
        """Record risk check metrics."""
        self.metrics['risk_checks_total'].labels(result=result).inc()
    
    def record_error(self, error_type: str, component: str):
        """Record error metrics."""
        self.metrics['error_rate'].labels(type=error_type, component=component).inc()
    
    def update_user_metrics(self):
        """Update user and position metrics."""
        try:
            # Count active users and positions
            active_users = len(set(
                pos.user.telegram_id for pos in db_manager.get_all_positions()
            ))
            active_positions = len(db_manager.get_all_positions())
            
            self.metrics['active_users'].set(active_users)
            self.metrics['active_positions'].set(active_positions)
            
            # Calculate total portfolio value
            total_value = 0.0
            for position in db_manager.get_all_positions():
                total_value += position.size * 50000  # Approximate BTC price
            
            self.metrics['portfolio_value'].set(total_value)
            
        except Exception as e:
            log.error(f"Error updating user metrics: {e}")
    
    def update_risk_metrics(self, user_id: int, metrics: Dict[str, float]):
        """Update risk metrics for a user."""
        for metric_name, value in metrics.items():
            self.metrics['risk_metrics'].labels(metric=metric_name, user_id=str(user_id)).set(value)
    
    def update_daily_pnl(self, user_id: int, pnl: float):
        """Update daily P&L for a user."""
        self.metrics['daily_pnl'].labels(user_id=str(user_id)).set(pnl)
    
    async def run_periodic_monitoring(self):
        """Run periodic monitoring tasks."""
        while True:
            try:
                # Run health checks
                health_checks = await self.run_health_checks()
                
                # Check for unhealthy components
                for check_name, check in health_checks.items():
                    if check.status == HealthStatus.UNHEALTHY:
                        await self.create_alert(
                            AlertLevel.CRITICAL,
                            f"System Component Unhealthy",
                            f"{check_name} is unhealthy: {check.error_message}",
                            metadata={'component': check_name, 'response_time': check.response_time_ms}
                        )
                    elif check.status == HealthStatus.DEGRADED:
                        await self.create_alert(
                            AlertLevel.WARNING,
                            f"System Component Degraded",
                            f"{check_name} is degraded: {check.error_message}",
                            metadata={'component': check_name, 'response_time': check.response_time_ms}
                        )
                
                # Update metrics
                self.update_user_metrics()
                
                # Check for unusual activity
                await self._check_unusual_activity()
                
                # Clean up old alerts (keep last 1000)
                if len(self.alerts) > 1000:
                    self.alerts = self.alerts[-1000:]
                
                # Wait 5 minutes before next check
                await asyncio.sleep(300)
                
            except Exception as e:
                log.error(f"Error in periodic monitoring: {e}")
                await asyncio.sleep(60)  # Wait 1 minute on error
    
    async def _check_unusual_activity(self):
        """Check for unusual trading activity."""
        try:
            # Check for high error rates
            recent_alerts = [a for a in self.alerts if 
                           a.timestamp > datetime.now(timezone.utc) - timedelta(hours=1)]
            
            error_alerts = [a for a in recent_alerts if a.level in [AlertLevel.ERROR, AlertLevel.CRITICAL]]
            
            if len(error_alerts) > 10:
                await self.create_alert(
                    AlertLevel.WARNING,
                    "High Error Rate Detected",
                    f"Detected {len(error_alerts)} errors in the last hour",
                    metadata={'error_count': len(error_alerts)}
                )
            
            # Check for unusual trading volume
            recent_trades = []
            for position in db_manager.get_all_positions():
                history = db_manager.get_hedge_history(position.user.telegram_id, limit=10)
                recent_trades.extend(history)
            
            if len(recent_trades) > 50:  # More than 50 trades in recent history
                await self.create_alert(
                    AlertLevel.WARNING,
                    "High Trading Activity",
                    f"Detected {len(recent_trades)} recent trades",
                    metadata={'trade_count': len(recent_trades)}
                )
                
        except Exception as e:
            log.error(f"Error checking unusual activity: {e}")
    
    def get_health_summary(self) -> Dict[str, Any]:
        """Get a summary of system health."""
        overall_health = self.get_overall_health()
        
        summary = {
            'overall_status': overall_health.value,
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'components': {}
        }
        
        for check_name, check in self.health_checks.items():
            summary['components'][check_name] = {
                'status': check.status.value,
                'response_time_ms': check.response_time_ms,
                'error_message': check.error_message
            }
        
        return summary
    
    def get_metrics_summary(self) -> Dict[str, Any]:
        """Get a summary of current metrics."""
        return {
            'active_users': self.metrics['active_users']._value.get(),
            'active_positions': self.metrics['active_positions']._value.get(),
            'portfolio_value': self.metrics['portfolio_value']._value.get(),
            'total_alerts': len(self.alerts),
            'recent_alerts': len([a for a in self.alerts if 
                                a.timestamp > datetime.now(timezone.utc) - timedelta(hours=1)])
        }

# Create global monitoring service instance
monitoring_service = MonitoringService()
