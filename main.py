import logging
import asyncio
import signal
import sys
from datetime import time
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler, 
    ConversationHandler, MessageHandler, filters
)
from telegram import InputFile

# Import all necessary components from our modules
import config
from bot.handlers import (
    # Core Commands
    start_command, help_command, monitor_risk_command, stop_monitoring_command,
    
    # Automation & Safety
    auto_hedge_command, set_large_trade_limit_command, adjust_threshold_start,
    adjust_delta_received, adjust_var_received, cancel_adjustment,
    
    # Reporting & Analytics
    hedge_status_command, hedge_history_command, chart_command, portfolio_risk_command,
    stress_test_command, export_data_command,
    
    # Trading Commands
    hedge_options_command, price_command,
    
    # Callback Handlers (for buttons)
    button_callback_handler, handle_export_callback,
    
    # Options Conversation Flow
    select_expiry, select_strategy, select_strike, confirm_hedge, cancel_conversation,
    
    # Background Jobs
    risk_check_job, send_daily_summary,
    
    # Conversation States (constants)
    SELECT_EXPIRY, SELECT_STRATEGY, SELECT_STRIKE, CONFIRM_HEDGE, 
    ADJUST_DELTA, ADJUST_VAR
)
from services.data_fetcher import data_fetcher_instance
from services.execution_engine import execution_engine
from services.monitoring import monitoring_service
from database import db_manager
from reporting import reporting_manager

# Import health check API
from api.health import start_health_server
import threading

# Setup structured logging
import structlog
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.JSONRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)

log = structlog.get_logger()

class HedgingBot:
    """Main application class for the hedging bot."""
    
    def __init__(self):
        self.application = None
        self.health_server_thread = None
        self.monitoring_task = None
        self.shutdown_event = asyncio.Event()
        
    async def initialize(self):
        """Initialize all components."""
        log.info("Initializing Hedging Bot...")
        
        try:
            # Validate critical configuration
            await self._validate_configuration()
            
            # Initialize database
            log.info("Initializing database...")
            db_manager.create_tables()
            
            # Initialize execution engine
            log.info("Initializing execution engine...")
            # Execution engine is initialized in its module
            
            # Initialize monitoring service
            log.info("Initializing monitoring service...")
            # Monitoring service is initialized in its module
            
            # Initialize Telegram bot
            log.info("Initializing Telegram bot...")
            self.application = Application.builder().token(config.settings.telegram_token).build()
            
            # Setup handlers
            await self._setup_handlers()
            
            # Start health check server
            await self._start_health_server()
            
            # Start monitoring background task
            await self._start_monitoring()
            
            log.info("Hedging Bot initialized successfully")
            
        except Exception as e:
            log.error("Failed to initialize Hedging Bot", error=str(e))
            await monitoring_service.create_alert(
                monitoring_service.AlertLevel.CRITICAL,
                "Bot Initialization Failed",
                f"Failed to initialize bot: {str(e)}"
            )
            raise
    
    async def _validate_configuration(self):
        """Validate critical configuration before startup."""
        log.info("Validating configuration...")
        
        # Check Telegram token
        if not config.settings.telegram_token:
            raise ValueError("TELEGRAM_TOKEN is required")
        
        # Check database connection
        try:
            db_manager.create_tables()
            log.info("Database connection validated")
        except Exception as e:
            raise ValueError(f"Database connection failed: {e}")
        
        # Check exchange API keys for real trading
        if config.settings.enable_real_trading:
            if not config.settings.exchange.bybit_api_key or not config.settings.exchange.bybit_secret:
                raise ValueError("Bybit API credentials are required for real trading")
            
            log.info("Exchange API configuration validated")
        
        # Validate trading settings
        if config.settings.trading.max_position_size_usd <= 0:
            raise ValueError("MAX_POSITION_SIZE_USD must be positive")
        
        if config.settings.trading.max_daily_loss_usd <= 0:
            raise ValueError("MAX_DAILY_LOSS_USD must be positive")
        
        if config.settings.trading.min_order_size_usd <= 0:
            raise ValueError("MIN_ORDER_SIZE_USD must be positive")
        
        log.info("Configuration validation completed successfully")
    
    async def _setup_handlers(self):
        """Setup all Telegram bot handlers."""
        
        # --- Conversation Handler for Adjusting Thresholds ---
        adjust_conv_handler = ConversationHandler(
            entry_points=[CommandHandler("adjust_threshold", adjust_threshold_start)],
            states={
                ADJUST_DELTA: [MessageHandler(filters.TEXT & ~filters.COMMAND, adjust_delta_received)],
                ADJUST_VAR: [MessageHandler(filters.TEXT & ~filters.COMMAND, adjust_var_received)],
            },
            fallbacks=[CommandHandler("cancel", cancel_adjustment)],
            conversation_timeout=300
        )
        
        # --- Conversation Handler for Options Hedging ---
        options_conv_handler = ConversationHandler(
            entry_points=[CommandHandler("hedge_options", hedge_options_command)],
            states={
                SELECT_EXPIRY: [CallbackQueryHandler(select_expiry, pattern="^expiry_|^cancel$")],
                SELECT_STRATEGY: [CallbackQueryHandler(select_strategy, pattern="^strategy_|^cancel$")],
                SELECT_STRIKE: [CallbackQueryHandler(select_strike, pattern="^strike_|^cancel$")],
                CONFIRM_HEDGE: [MessageHandler(filters.TEXT & ~filters.COMMAND, confirm_hedge)],
            },
            fallbacks=[CallbackQueryHandler(cancel_conversation, pattern="^cancel$")],
            conversation_timeout=600
        )

        # Register conversation handlers first to ensure they have priority
        self.application.add_handler(adjust_conv_handler)
        self.application.add_handler(options_conv_handler)

        # --- Register ALL Standard Command Handlers ---
        command_handlers = {
            "start": start_command, 
            "help": help_command, 
            "monitor_risk": monitor_risk_command,
            "stop_monitoring": stop_monitoring_command, 
            "auto_hedge": auto_hedge_command,
            "set_large_trade_limit": set_large_trade_limit_command, 
            "hedge_status": hedge_status_command,
            "hedge_history": hedge_history_command, 
            "chart": chart_command, 
            "portfolio_risk": portfolio_risk_command,
            "stress_test": stress_test_command, 
            "export_data": export_data_command, 
            "price": price_command,
            "hedge_options": hedge_options_command,
            "ml_mode": ml_mode_command
        }
        for command, handler in command_handlers.items():
            self.application.add_handler(CommandHandler(command, handler))
        
        # --- Register the General Callback Handler for non-conversation buttons ---
        self.application.add_handler(CallbackQueryHandler(button_callback_handler))

        # --- Schedule Background Jobs ---
        job_queue = self.application.job_queue
        
        # Risk check job - every 60 seconds
        job_queue.run_repeating(risk_check_job, interval=60, first=10)
        
        # Daily summary job - at 8 AM UTC
        job_queue.run_daily(send_daily_summary, time=time(hour=8, minute=0))
        
        log.info("Background jobs (risk check, daily summary) have been scheduled.")
    
    async def _start_health_server(self):
        """Start the health check server in a separate thread."""
        def run_health_server():
            import uvicorn
            uvicorn.run(
                "api.health:app",
                host="0.0.0.0",
                port=config.settings.monitoring.health_check_port,
                log_level="info"
            )
        
        self.health_server_thread = threading.Thread(target=run_health_server, daemon=True)
        self.health_server_thread.start()
        log.info(f"Health check server started on port {config.settings.monitoring.health_check_port}")
    
    async def _start_monitoring(self):
        """Start the monitoring background task."""
        self.monitoring_task = asyncio.create_task(monitoring_service.run_periodic_monitoring())
        log.info("Monitoring background task started")
    
    async def run(self):
        """Run the bot."""
        log.info("Starting Hedging Bot...")
        
        try:
            # Start the bot
            await self.application.initialize()
            await self.application.start()
            
            log.info("Bot is polling for updates...")
            await self.application.run_polling()
            
        except Exception as e:
            log.error("Error running bot", error=str(e))
            await monitoring_service.create_alert(
                monitoring_service.AlertLevel.CRITICAL,
                "Bot Runtime Error",
                f"Bot encountered runtime error: {str(e)}"
            )
            raise
    
    async def shutdown(self):
        """Graceful shutdown of the bot."""
        log.info("Shutting down Hedging Bot...")
        
        try:
            # Stop the bot
            if self.application:
                await self.application.stop()
                await self.application.shutdown()
            
            # Cancel monitoring task
            if self.monitoring_task:
                self.monitoring_task.cancel()
                try:
                    await self.monitoring_task
                except asyncio.CancelledError:
                    pass
            
            # Close data fetcher connections
            await data_fetcher_instance.close_connections()
            
            # Close execution engine connections
            await execution_engine.close_connections()
            
            log.info("Hedging Bot shutdown complete.")
            
        except Exception as e:
            log.error("Error during shutdown", error=str(e))

def signal_handler(signum, frame):
    """Handle shutdown signals."""
    log.info(f"Received signal {signum}, initiating shutdown...")
    sys.exit(0)

async def main():
    """Main entry point."""
    # Setup signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    bot = HedgingBot()
    
    try:
        # Initialize the bot
        await bot.initialize()
        
        # Run the bot
        await bot.run()
        
    except KeyboardInterrupt:
        log.info("Received keyboard interrupt")
    except Exception as e:
        log.error("Unexpected error in main", error=str(e))
        await monitoring_service.create_alert(
            monitoring_service.AlertLevel.CRITICAL,
            "Bot Fatal Error",
            f"Bot encountered fatal error: {str(e)}"
        )
    finally:
        # Graceful shutdown
        await bot.shutdown()

if __name__ == "__main__":
    # Run the main function
    asyncio.run(main())