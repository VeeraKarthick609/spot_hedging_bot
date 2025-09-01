import logging
import asyncio
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone, timedelta
from sqlalchemy import create_engine, Column, Integer, String, Float, Boolean, DateTime, Text, ForeignKey, Index
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, relationship
from sqlalchemy.pool import QueuePool
from sqlalchemy.exc import SQLAlchemyError
import json
from contextlib import contextmanager

from config import settings

log = logging.getLogger(__name__)

Base = declarative_base()

class User(Base):
    """User table for authentication and user management."""
    __tablename__ = 'users'
    
    id = Column(Integer, primary_key=True)
    telegram_id = Column(Integer, unique=True, nullable=False)
    username = Column(String(100), nullable=True)
    first_name = Column(String(100), nullable=True)
    last_name = Column(String(100), nullable=True)
    is_active = Column(Boolean, default=True)
    is_admin = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # Relationships
    positions = relationship("Position", back_populates="user")
    hedge_history = relationship("HedgeHistory", back_populates="user")
    portfolio_holdings = relationship("PortfolioHolding", back_populates="user")

class Position(Base):
    """User position configurations and risk settings."""
    __tablename__ = 'positions'
    
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey('users.id'), nullable=False)
    asset = Column(String(20), nullable=False)
    spot_symbol = Column(String(50), nullable=False)
    perp_symbol = Column(String(50), nullable=False)
    size = Column(Float, nullable=False)
    delta_threshold = Column(Float, nullable=False)
    var_threshold = Column(Float, nullable=True)
    auto_hedge_enabled = Column(Boolean, default=False)
    daily_summary_enabled = Column(Boolean, default=True)
    large_trade_threshold = Column(Float, nullable=True)
    slow_ma = Column(Integer, default=20)
    fast_ma = Column(Integer, default=10)
    use_regime_filter = Column(Boolean, default=False)
    hedge_ratio = Column(Float, default=1.0)
    is_active = Column(Boolean, default=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # Relationships
    user = relationship("User", back_populates="positions")
    
    # Indexes for performance
    __table_args__ = (
        Index('idx_user_asset', 'user_id', 'asset'),
        Index('idx_active_positions', 'is_active'),
    )

class HedgeHistory(Base):
    """Complete audit trail of all hedge actions."""
    __tablename__ = 'hedge_history'
    
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey('users.id'), nullable=False)
    timestamp = Column(DateTime, default=datetime.utcnow)
    hedge_type = Column(String(20), nullable=False)  # 'perp', 'option'
    action = Column(String(20), nullable=False)  # 'short', 'long', 'buy_put', 'sell_call'
    size = Column(Float, nullable=False)
    symbol = Column(String(50), nullable=False)
    price = Column(Float, nullable=True)
    total_cost_usd = Column(Float, nullable=True)
    fees_usd = Column(Float, nullable=True)
    slippage_usd = Column(Float, nullable=True)
    venue = Column(String(20), nullable=True)  # 'bybit', 'deribit', 'okx'
    order_id = Column(String(100), nullable=True)
    status = Column(String(20), default='completed')  # 'pending', 'completed', 'failed', 'cancelled'
    details = Column(Text, nullable=True)  # JSON string with additional data
    error_message = Column(Text, nullable=True)
    
    # Relationships
    user = relationship("User", back_populates="hedge_history")
    
    # Indexes for performance
    __table_args__ = (
        Index('idx_user_timestamp', 'user_id', 'timestamp'),
        Index('idx_hedge_type', 'hedge_type'),
        Index('idx_status', 'status'),
    )

class PortfolioHolding(Base):
    """Current portfolio holdings across all asset types."""
    __tablename__ = 'portfolio_holdings'
    
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey('users.id'), nullable=False)
    asset_symbol = Column(String(50), nullable=False)
    asset_type = Column(String(20), nullable=False)  # 'spot', 'perp', 'option'
    quantity = Column(Float, nullable=False)
    avg_price = Column(Float, nullable=True)
    unrealized_pnl = Column(Float, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # Relationships
    user = relationship("User", back_populates="portfolio_holdings")
    
    # Unique constraint
    __table_args__ = (
        Index('idx_user_symbol', 'user_id', 'asset_symbol', unique=True),
        Index('idx_asset_type', 'asset_type'),
    )

class RiskMetrics(Base):
    """Historical risk metrics for analysis and compliance."""
    __tablename__ = 'risk_metrics'
    
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey('users.id'), nullable=False)
    timestamp = Column(DateTime, default=datetime.utcnow)
    total_delta_usd = Column(Float, nullable=False)
    total_gamma_usd = Column(Float, nullable=True)
    total_vega_usd = Column(Float, nullable=True)
    total_theta_usd = Column(Float, nullable=True)
    var_95_1d = Column(Float, nullable=True)
    portfolio_value_usd = Column(Float, nullable=False)
    leverage_ratio = Column(Float, nullable=True)
    
    # Indexes for performance
    __table_args__ = (
        Index('idx_user_timestamp_risk', 'user_id', 'timestamp'),
    )

class ExchangeCredentials(Base):
    """Securely stored exchange API credentials."""
    __tablename__ = 'exchange_credentials'
    
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey('users.id'), nullable=False)
    exchange = Column(String(20), nullable=False)  # 'bybit', 'deribit', 'okx'
    api_key = Column(String(255), nullable=False)
    secret_key = Column(String(255), nullable=False)
    passphrase = Column(String(255), nullable=True)  # For OKX
    is_testnet = Column(Boolean, default=True)
    is_active = Column(Boolean, default=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    # Unique constraint
    __table_args__ = (
        Index('idx_user_exchange', 'user_id', 'exchange', unique=True),
    )

class DatabaseManager:
    """Production-ready database manager with connection pooling and error handling."""
    
    def __init__(self):
        self.engine = None
        self.SessionLocal = None
        self._initialize_engine()
    
    def _initialize_engine(self):
        """Initialize SQLAlchemy engine with connection pooling."""
        try:
            self.engine = create_engine(
                settings.database.url,
                poolclass=QueuePool,
                pool_size=10,
                max_overflow=20,
                pool_pre_ping=True,
                pool_recycle=3600,
                echo=settings.debug
            )
            self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)
            log.info("Database engine initialized successfully")
        except Exception as e:
            log.error(f"Failed to initialize database engine: {e}")
            raise
    
    def create_tables(self):
        """Create all tables if they don't exist."""
        try:
            Base.metadata.create_all(bind=self.engine)
            log.info("Database tables created successfully")
        except Exception as e:
            log.error(f"Failed to create database tables: {e}")
            raise
    
    @contextmanager
    def get_session(self):
        """Context manager for database sessions with automatic cleanup."""
        session = self.SessionLocal()
        try:
            yield session
            session.commit()
        except Exception as e:
            session.rollback()
            log.error(f"Database session error: {e}")
            raise
        finally:
            session.close()
    
    def get_or_create_user(self, telegram_id: int, username: str = None, first_name: str = None, last_name: str = None) -> User:
        """Get existing user or create new one."""
        with self.get_session() as session:
            user = session.query(User).filter(User.telegram_id == telegram_id).first()
            if not user:
                user = User(
                    telegram_id=telegram_id,
                    username=username,
                    first_name=first_name,
                    last_name=last_name
                )
                session.add(user)
                session.commit()
                session.refresh(user)
                log.info(f"Created new user: {telegram_id}")
            return user
    
    def upsert_position(self, telegram_id: int, data: Dict[str, Any]) -> Position:
        """Insert or update a user's position."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            position = session.query(Position).filter(
                Position.user_id == user.id,
                Position.asset == data['asset'],
                Position.is_active == True
            ).first()
            
            if position:
                # Update existing position
                for key, value in data.items():
                    if hasattr(position, key):
                        setattr(position, key, value)
                position.updated_at = datetime.utcnow()
            else:
                # Create new position
                position = Position(user_id=user.id, **data)
                session.add(position)
            
            session.commit()
            session.refresh(position)
            log.info(f"Upserted position for user {telegram_id}: {data['asset']}")
            return position
    
    def get_position(self, telegram_id: int, asset: str = None) -> Optional[Position]:
        """Get user's active position."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            query = session.query(Position).filter(
                Position.user_id == user.id,
                Position.is_active == True
            )
            if asset:
                query = query.filter(Position.asset == asset)
            return query.first()
    
    def get_all_positions(self) -> List[Position]:
        """Get all active positions for background processing."""
        with self.get_session() as session:
            return session.query(Position).filter(Position.is_active == True).all()
    
    def delete_position(self, telegram_id: int, asset: str = None):
        """Soft delete user's position(s)."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            query = session.query(Position).filter(
                Position.user_id == user.id,
                Position.is_active == True
            )
            if asset:
                query = query.filter(Position.asset == asset)
            
            positions = query.all()
            for position in positions:
                position.is_active = False
                position.updated_at = datetime.utcnow()
            
            session.commit()
            log.info(f"Deleted position(s) for user {telegram_id}")
    
    def log_hedge(self, telegram_id: int, hedge_data: Dict[str, Any]) -> HedgeHistory:
        """Log a hedge action to the history."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            hedge = HedgeHistory(user_id=user.id, **hedge_data)
            session.add(hedge)
            session.commit()
            session.refresh(hedge)
            log.info(f"Logged hedge action for user {telegram_id}: {hedge_data['action']}")
            return hedge
    
    def get_hedge_history(self, telegram_id: int, limit: int = 10) -> List[HedgeHistory]:
        """Get user's hedge history."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            return session.query(HedgeHistory).filter(
                HedgeHistory.user_id == user.id
            ).order_by(HedgeHistory.timestamp.desc()).limit(limit).all()
    
    def upsert_holding(self, telegram_id: int, symbol: str, asset_type: str, quantity_change: float, avg_price: float = None):
        """Update portfolio holdings."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            holding = session.query(PortfolioHolding).filter(
                PortfolioHolding.user_id == user.id,
                PortfolioHolding.asset_symbol == symbol
            ).first()
            
            if holding:
                # Update existing holding
                new_quantity = holding.quantity + quantity_change
                if abs(new_quantity) < 1e-9:  # Effectively zero
                    session.delete(holding)
                    log.info(f"Removed holding for user {telegram_id}: {symbol}")
                else:
                    holding.quantity = new_quantity
                    if avg_price:
                        # Update average price (simplified calculation)
                        holding.avg_price = avg_price
                    holding.updated_at = datetime.utcnow()
            else:
                # Create new holding
                if abs(quantity_change) > 1e-9:
                    holding = PortfolioHolding(
                        user_id=user.id,
                        asset_symbol=symbol,
                        asset_type=asset_type,
                        quantity=quantity_change,
                        avg_price=avg_price
                    )
                    session.add(holding)
            
            session.commit()
    
    def get_holdings(self, telegram_id: int) -> List[PortfolioHolding]:
        """Get user's current holdings."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            return session.query(PortfolioHolding).filter(
                PortfolioHolding.user_id == user.id
            ).all()
    
    def clear_holdings(self, telegram_id: int):
        """Clear all holdings for a user."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            session.query(PortfolioHolding).filter(
                PortfolioHolding.user_id == user.id
            ).delete()
            session.commit()
            log.info(f"Cleared all holdings for user {telegram_id}")
    
    def save_risk_metrics(self, telegram_id: int, metrics: Dict[str, Any]) -> RiskMetrics:
        """Save risk metrics for analysis."""
        user = self.get_or_create_user(telegram_id)
        
        with self.get_session() as session:
            risk_metric = RiskMetrics(user_id=user.id, **metrics)
            session.add(risk_metric)
            session.commit()
            session.refresh(risk_metric)
            return risk_metric
    
    def get_risk_metrics_history(self, telegram_id: int, days: int = 30) -> List[RiskMetrics]:
        """Get historical risk metrics."""
        user = self.get_or_create_user(telegram_id)
        cutoff_date = datetime.utcnow() - timedelta(days=days)
        
        with self.get_session() as session:
            return session.query(RiskMetrics).filter(
                RiskMetrics.user_id == user.id,
                RiskMetrics.timestamp >= cutoff_date
            ).order_by(RiskMetrics.timestamp.desc()).all()

# Create global database manager instance
db_manager = DatabaseManager()

# Initialize database on import
try:
    db_manager.create_tables()
except Exception as e:
    log.error(f"Failed to initialize database: {e}")
    # Don't raise here to allow the application to start in development mode