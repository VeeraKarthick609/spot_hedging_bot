import os
from typing import Optional, Dict, Any
from pydantic import BaseSettings, Field, validator
from pydantic_settings import BaseSettings
import logging

class DatabaseSettings(BaseSettings):
    """Database configuration settings."""
    host: str = Field(default="localhost", env="DB_HOST")
    port: int = Field(default=5432, env="DB_PORT")
    name: str = Field(default="hedging_bot", env="DB_NAME")
    user: str = Field(default="postgres", env="DB_USER")
    password: str = Field(default="", env="DB_PASSWORD")
    ssl_mode: str = Field(default="prefer", env="DB_SSL_MODE")
    
    @property
    def url(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.name}?sslmode={self.ssl_mode}"

class RedisSettings(BaseSettings):
    """Redis configuration settings."""
    host: str = Field(default="localhost", env="REDIS_HOST")
    port: int = Field(default=6379, env="REDIS_PORT")
    password: Optional[str] = Field(default=None, env="REDIS_PASSWORD")
    db: int = Field(default=0, env="REDIS_DB")
    
    @property
    def url(self) -> str:
        if self.password:
            return f"redis://:{self.password}@{self.host}:{self.port}/{self.db}"
        return f"redis://{self.host}:{self.port}/{self.db}"

class AWSSettings(BaseSettings):
    """AWS configuration settings."""
    region: str = Field(default="us-east-1", env="AWS_REGION")
    access_key_id: Optional[str] = Field(default=None, env="AWS_ACCESS_KEY_ID")
    secret_access_key: Optional[str] = Field(default=None, env="AWS_SECRET_ACCESS_KEY")
    s3_bucket: Optional[str] = Field(default=None, env="AWS_S3_BUCKET")
    cloudwatch_log_group: Optional[str] = Field(default=None, env="AWS_CLOUDWATCH_LOG_GROUP")

class KiteSettings(BaseSettings):
    """Kite/Zerodha API configuration settings."""
    api_key: str = Field(..., env="KITE_API_KEY")
    api_secret: str = Field(..., env="KITE_API_SECRET")
    access_token: Optional[str] = Field(default=None, env="KITE_ACCESS_TOKEN")
    user_id: Optional[str] = Field(default=None, env="KITE_USER_ID")
    password: Optional[str] = Field(default=None, env="KITE_PASSWORD")
    pin: Optional[str] = Field(default=None, env="KITE_PIN")
    is_paper_trading: bool = Field(default=True, env="KITE_PAPER_TRADING")

class ExchangeSettings(BaseSettings):
    """Exchange API configuration settings."""
    bybit_api_key: Optional[str] = Field(default=None, env="BYBIT_API_KEY")
    bybit_secret: Optional[str] = Field(default=None, env="BYBIT_SECRET")
    bybit_testnet: bool = Field(default=False, env="BYBIT_TESTNET")
    
    deribit_api_key: Optional[str] = Field(default=None, env="DERIBIT_API_KEY")
    deribit_secret: Optional[str] = Field(default=None, env="DERIBIT_SECRET")
    deribit_testnet: bool = Field(default=False, env="DERIBIT_TESTNET")
    
    okx_api_key: Optional[str] = Field(default=None, env="OKX_API_KEY")
    okx_secret: Optional[str] = Field(default=None, env="OKX_SECRET")
    okx_passphrase: Optional[str] = Field(default=None, env="OKX_PASSPHRASE")
    okx_testnet: bool = Field(default=False, env="OKX_TESTNET")

class IndianMarketSettings(BaseSettings):
    """Indian market specific settings."""
    market_type: str = Field(default="equity", env="MARKET_TYPE")  # equity, fno, currency
    default_index: str = Field(default="NIFTY 50", env="DEFAULT_INDEX")
    trading_hours_start: str = Field(default="09:15", env="TRADING_HOURS_START")
    trading_hours_end: str = Field(default="15:30", env="TRADING_HOURS_END")
    timezone: str = Field(default="Asia/Kolkata", env="TIMEZONE")
    
    # SEBI Compliance
    max_position_size_pct: float = Field(default=5.0, env="MAX_POSITION_SIZE_PCT")  # Max 5% of portfolio
    circuit_limit_pct: float = Field(default=20.0, env="CIRCUIT_LIMIT_PCT")  # 20% circuit limit
    margin_requirement_pct: float = Field(default=15.0, env="MARGIN_REQUIREMENT_PCT")  # 15% margin
    
    # F&O Specific
    max_fno_positions: int = Field(default=10, env="MAX_FNO_POSITIONS")
    max_fno_value: float = Field(default=1000000.0, env="MAX_FNO_VALUE")  # 10L limit
    
    @validator('market_type')
    def validate_market_type(cls, v):
        valid_types = ['equity', 'fno', 'currency']
        if v not in valid_types:
            raise ValueError(f'Market type must be one of {valid_types}')
        return v

class TradingSettings(BaseSettings):
    """Trading configuration settings."""
    max_position_size_usd: float = Field(default=100000.0, env="MAX_POSITION_SIZE_USD")
    max_daily_loss_usd: float = Field(default=5000.0, env="MAX_DAILY_LOSS_USD")
    max_slippage_pct: float = Field(default=0.5, env="MAX_SLIPPAGE_PCT")
    min_order_size_usd: float = Field(default=10.0, env="MIN_ORDER_SIZE_USD")
    max_orders_per_minute: int = Field(default=10, env="MAX_ORDERS_PER_MINUTE")
    default_delta_threshold_usd: float = Field(default=1000.0, env="DEFAULT_DELTA_THRESHOLD_USD")
    default_var_threshold_usd: float = Field(default=5000.0, env="DEFAULT_VAR_THRESHOLD_USD")
    
    @validator('max_slippage_pct')
    def validate_slippage(cls, v):
        if v <= 0 or v > 10:
            raise ValueError('Slippage must be between 0 and 10 percent')
        return v

class MonitoringSettings(BaseSettings):
    """Monitoring and alerting configuration."""
    sentry_dsn: Optional[str] = Field(default=None, env="SENTRY_DSN")
    telegram_admin_chat_id: Optional[str] = Field(default=None, env="TELEGRAM_ADMIN_CHAT_ID")
    health_check_port: int = Field(default=8000, env="HEALTH_CHECK_PORT")
    metrics_port: int = Field(default=9090, env="METRICS_PORT")
    log_level: str = Field(default="INFO", env="LOG_LEVEL")
    
    @validator('log_level')
    def validate_log_level(cls, v):
        valid_levels = ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL']
        if v.upper() not in valid_levels:
            raise ValueError(f'Log level must be one of {valid_levels}')
        return v.upper()

class Settings(BaseSettings):
    """Main application settings."""
    # Core settings
    telegram_token: str = Field(..., env="TELEGRAM_TOKEN")
    environment: str = Field(default="development", env="ENVIRONMENT")
    debug: bool = Field(default=False, env="DEBUG")
    
    # Sub-settings
    database: DatabaseSettings = DatabaseSettings()
    redis: RedisSettings = RedisSettings()
    aws: AWSSettings = AWSSettings()
    kite: KiteSettings = KiteSettings()
    exchange: ExchangeSettings = ExchangeSettings()
    indian_market: IndianMarketSettings = IndianMarketSettings()
    trading: TradingSettings = TradingSettings()
    monitoring: MonitoringSettings = MonitoringSettings()
    
    # Feature flags
    enable_real_trading: bool = Field(default=False, env="ENABLE_REAL_TRADING")
    enable_ml_predictions: bool = Field(default=False, env="ENABLE_ML_PREDICTIONS")  # Disabled for Indian markets
    enable_backtesting: bool = Field(default=True, env="ENABLE_BACKTESTING")
    enable_risk_limits: bool = Field(default=True, env="ENABLE_RISK_LIMITS")
    enable_indian_markets: bool = Field(default=True, env="ENABLE_INDIAN_MARKETS")
    
    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False

# Create global settings instance
settings = Settings()

# Configure logging
logging.basicConfig(
    level=getattr(logging, settings.monitoring.log_level),
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("bot_activity.log")
    ]
)

# Suppress noisy loggers
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger("ccxt").setLevel(logging.WARNING)

# Validate critical settings for Indian markets
if settings.enable_indian_markets:
    if not settings.kite.api_key or not settings.kite.api_secret:
        raise ValueError("Kite API credentials are required for Indian markets")
    
    if settings.enable_ml_predictions:
        logging.warning("ML predictions are enabled but not recommended for Indian markets. Consider disabling.")

# Validate critical settings
if settings.enable_real_trading:
    if not all([settings.exchange.bybit_api_key, settings.exchange.bybit_secret]):
        raise ValueError("Real trading enabled but Bybit API credentials not configured")
    
    if not settings.monitoring.sentry_dsn:
        logging.warning("Real trading enabled but Sentry DSN not configured - error tracking disabled")

# Export for backward compatibility
TELEGRAM_TOKEN = settings.telegram_token
