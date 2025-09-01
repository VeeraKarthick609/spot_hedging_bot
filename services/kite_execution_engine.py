import asyncio
import logging
from typing import Dict, Any, Optional, List, Tuple
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass
from enum import Enum
import json
from kiteconnect import KiteConnect
from kiteconnect.exceptions import KiteException
import pytz

from config import settings
from database import db_manager
from services.kite_data_fetcher import kite_data_fetcher

log = logging.getLogger(__name__)

class OrderStatus(Enum):
    PENDING = "pending"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"
    EXPIRED = "expired"

class OrderType(Enum):
    MARKET = "MARKET"
    LIMIT = "LIMIT"
    STOP_MARKET = "STOP_MARKET"
    STOP_LIMIT = "STOP_LIMIT"

class ProductType(Enum):
    CNC = "CNC"  # Cash and Carry
    MIS = "MIS"  # Margin Intraday Square Off
    NRML = "NRML"  # Normal

@dataclass
class KiteOrderRequest:
    """Order request for Kite trading."""
    symbol: str
    side: str  # 'BUY' or 'SELL'
    order_type: OrderType
    quantity: int
    price: Optional[float] = None
    stop_price: Optional[float] = None
    product: ProductType = ProductType.NRML
    validity: str = "DAY"
    disclosed_quantity: Optional[int] = None
    trigger_price: Optional[float] = None
    square_off: Optional[float] = None
    stop_loss: Optional[float] = None
    trailing_stop_loss: Optional[float] = None

@dataclass
class KiteOrderResult:
    """Result of a Kite order execution."""
    success: bool
    order_id: Optional[str] = None
    status: OrderStatus = OrderStatus.REJECTED
    filled_quantity: int = 0
    avg_fill_price: float = 0.0
    total_cost: float = 0.0
    fees: float = 0.0
    slippage: float = 0.0
    exchange_order_id: Optional[str] = None
    error_message: Optional[str] = None
    timestamp: datetime = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now(timezone.utc)

class SEBICompliance:
    """SEBI compliance and Indian market regulations."""
    
    @staticmethod
    def check_circuit_limits(symbol: str, price: float, side: str) -> Dict[str, Any]:
        """Check if order violates circuit limits."""
        # Simplified circuit limit check
        # In production, you'd fetch actual circuit limits from exchange
        circuit_limit = settings.indian_market.circuit_limit_pct / 100
        
        return {
            'passed': True,  # Placeholder - implement actual logic
            'reason': None
        }
    
    @staticmethod
    def check_position_limits(positions: List[Dict], new_order: KiteOrderRequest) -> Dict[str, Any]:
        """Check SEBI position limits."""
        # Check F&O position limits
        if new_order.product == ProductType.NRML:
            total_fno_value = sum(pos.get('value', 0) for pos in positions if pos.get('product') == 'NRML')
            new_order_value = new_order.quantity * (new_order.price or 0)
            
            if total_fno_value + new_order_value > settings.indian_market.max_fno_value:
                return {
                    'passed': False,
                    'reason': f"F&O position limit exceeded: {total_fno_value + new_order_value:,.0f} > {settings.indian_market.max_fno_value:,.0f}"
                }
        
        return {'passed': True}
    
    @staticmethod
    def check_trading_hours() -> bool:
        """Check if market is open for trading."""
        return kite_data_fetcher.is_market_open()

class KiteExecutionEngine:
    """Indian market execution engine using Kite Connect API."""
    
    def __init__(self):
        self.kite = None
        self.rate_limiter = asyncio.Semaphore(5)  # 5 requests per second
        self.order_cache: Dict[str, Dict[str, Any]] = {}
        self._initialize_kite()
    
    def _initialize_kite(self):
        """Initialize Kite Connect API."""
        try:
            self.kite = KiteConnect(api_key=settings.kite.api_key)
            
            if settings.kite.access_token:
                self.kite.set_access_token(settings.kite.access_token)
                log.info("Kite execution engine initialized with access token")
            else:
                log.warning("No access token provided. Authentication required.")
                
        except Exception as e:
            log.error(f"Failed to initialize Kite execution engine: {e}")
            raise
    
    def set_access_token(self, access_token: str):
        """Set access token for trading."""
        try:
            self.kite.set_access_token(access_token)
            log.info("Access token set for execution engine")
        except Exception as e:
            log.error(f"Failed to set access token: {e}")
    
    async def execute_order(self, order_request: KiteOrderRequest, telegram_id: int) -> KiteOrderResult:
        """Execute an order with full risk management and SEBI compliance."""
        
        # 1. Pre-trade compliance checks
        compliance_check = await self._perform_compliance_checks(order_request, telegram_id)
        if not compliance_check['passed']:
            return KiteOrderResult(
                success=False,
                error_message=compliance_check['reason']
            )
        
        # 2. Check market hours
        if not SEBICompliance.check_trading_hours():
            return KiteOrderResult(
                success=False,
                error_message="Market is closed. Trading hours: 9:15 AM - 3:30 PM IST"
            )
        
        # 3. Execute the order
        try:
            async with self.rate_limiter:
                # Prepare order parameters
                order_params = {
                    'tradingsymbol': order_request.symbol,
                    'transaction_type': order_request.side,
                    'quantity': order_request.quantity,
                    'product': order_request.product.value,
                    'order_type': order_request.order_type.value,
                    'validity': order_request.validity
                }
                
                if order_request.price:
                    order_params['price'] = order_request.price
                
                if order_request.trigger_price:
                    order_params['trigger_price'] = order_request.trigger_price
                
                if order_request.disclosed_quantity:
                    order_params['disclosed_quantity'] = order_request.disclosed_quantity
                
                # Place the order
                order_response = self.kite.place_order(
                    variety=self.kite.VARIETY_REGULAR,
                    **order_params
                )
                
                log.info(f"Order placed successfully: {order_response}")
                
                # 4. Process the result
                result = await self._process_order_result(order_response, order_request)
                
                # 5. Log the trade
                if result.success:
                    await self._log_trade(result, telegram_id, order_request)
                
                return result
                
        except KiteException as e:
            log.error(f"Kite API error executing order: {e}")
            return KiteOrderResult(
                success=False,
                error_message=f"Kite API error: {str(e)}"
            )
        except Exception as e:
            log.error(f"Unexpected error executing order: {e}")
            return KiteOrderResult(
                success=False,
                error_message=f"Unexpected error: {str(e)}"
            )
    
    async def _perform_compliance_checks(self, order_request: KiteOrderRequest, telegram_id: int) -> Dict[str, Any]:
        """Perform SEBI compliance and risk checks before order execution."""
        
        # 1. Check order size limits
        estimated_value = order_request.quantity * (order_request.price or 0)
        if estimated_value < settings.trading.min_order_size_usd:
            return {
                'passed': False,
                'reason': f"Order value ₹{estimated_value:.2f} below minimum ₹{settings.trading.min_order_size_usd}"
            }
        
        if estimated_value > settings.trading.max_position_size_usd:
            return {
                'passed': False,
                'reason': f"Order value ₹{estimated_value:.2f} exceeds maximum ₹{settings.trading.max_position_size_usd}"
            }
        
        # 2. Check daily loss limits
        daily_pnl = await self._get_daily_pnl(telegram_id)
        if daily_pnl < -settings.trading.max_daily_loss_usd:
            return {
                'passed': False,
                'reason': f"Daily loss limit exceeded: ₹{daily_pnl:.2f}"
            }
        
        # 3. Check rate limits
        if not await self._check_rate_limits(telegram_id):
            return {
                'passed': False,
                'reason': "Rate limit exceeded"
            }
        
        # 4. Check circuit limits
        circuit_check = SEBICompliance.check_circuit_limits(
            order_request.symbol, 
            order_request.price or 0, 
            order_request.side
        )
        if not circuit_check['passed']:
            return circuit_check
        
        # 5. Check position limits
        positions = await kite_data_fetcher.get_positions()
        if positions:
            position_check = SEBICompliance.check_position_limits(
                positions.get('net', []), 
                order_request
            )
            if not position_check['passed']:
                return position_check
        
        return {'passed': True}
    
    async def _get_daily_pnl(self, telegram_id: int) -> float:
        """Calculate daily P&L for a user."""
        today = datetime.now(timezone.utc).date()
        
        # Get today's trades
        history = db_manager.get_hedge_history(telegram_id, limit=100)
        daily_pnl = 0.0
        
        for trade in history:
            trade_date = trade.timestamp.date()
            if trade_date == today:
                # Simplified P&L calculation
                if trade.action in ['SELL', 'SHORT']:
                    daily_pnl += trade.total_cost_usd or 0
                else:
                    daily_pnl -= trade.total_cost_usd or 0
        
        return daily_pnl
    
    async def _check_rate_limits(self, telegram_id: int) -> bool:
        """Check if user has exceeded rate limits."""
        # Simple rate limiting: max 10 orders per minute per user
        current_time = datetime.now(timezone.utc)
        one_minute_ago = current_time - timedelta(minutes=1)
        
        # Count recent orders
        recent_orders = 0
        for order_id, order_data in self.order_cache.items():
            if (order_data.get('telegram_id') == telegram_id and 
                order_data.get('timestamp', current_time) > one_minute_ago):
                recent_orders += 1
        
        return recent_orders < settings.trading.max_orders_per_minute
    
    async def _process_order_result(self, order_response: str, order_request: KiteOrderRequest) -> KiteOrderResult:
        """Process the order response and get order details."""
        
        try:
            # Get order details
            order_details = self.kite.order_history(order_response)
            
            if not order_details:
                return KiteOrderResult(
                    success=False,
                    error_message="Could not fetch order details"
                )
            
            # Get the latest order status
            latest_order = order_details[-1]
            
            status = OrderStatus(latest_order.get('status', 'REJECTED').lower())
            filled_quantity = int(latest_order.get('filled_quantity', 0))
            avg_price = float(latest_order.get('average_price', 0))
            total_cost = filled_quantity * avg_price if avg_price > 0 else 0
            
            # Calculate fees (simplified)
            fees = total_cost * 0.0005  # 0.05% brokerage
            
            return KiteOrderResult(
                success=status in [OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED],
                order_id=order_response,
                status=status,
                filled_quantity=filled_quantity,
                avg_fill_price=avg_price,
                total_cost=total_cost,
                fees=fees,
                exchange_order_id=latest_order.get('exchange_order_id')
            )
            
        except Exception as e:
            log.error(f"Error processing order result: {e}")
            return KiteOrderResult(
                success=False,
                error_message=f"Error processing order: {str(e)}"
            )
    
    async def _log_trade(self, result: KiteOrderResult, telegram_id: int, order_request: KiteOrderRequest):
        """Log the trade to the database."""
        
        hedge_data = {
            'hedge_type': 'equity' if order_request.product == ProductType.CNC else 'fno',
            'action': order_request.side.lower(),
            'size': result.filled_quantity,
            'symbol': order_request.symbol,
            'price': result.avg_fill_price,
            'total_cost_usd': result.total_cost,
            'fees_usd': result.fees,
            'slippage_usd': result.slippage,
            'venue': 'kite',
            'order_id': result.order_id,
            'status': result.status.value,
            'details': json.dumps({
                'order_type': order_request.order_type.value,
                'product': order_request.product.value,
                'validity': order_request.validity
            })
        }
        
        # Log to database
        db_manager.log_hedge(telegram_id, hedge_data)
        
        # Update portfolio holdings
        quantity_change = result.filled_quantity
        if order_request.side == 'SELL':
            quantity_change = -quantity_change
        
        db_manager.upsert_holding(
            telegram_id,
            order_request.symbol,
            'equity' if order_request.product == ProductType.CNC else 'fno',
            quantity_change,
            result.avg_fill_price
        )
        
        # Cache order for rate limiting
        self.order_cache[result.order_id] = {
            'telegram_id': telegram_id,
            'timestamp': result.timestamp
        }
    
    async def cancel_order(self, order_id: str) -> bool:
        """Cancel an existing order."""
        try:
            async with self.rate_limiter:
                self.kite.cancel_order(
                    variety=self.kite.VARIETY_REGULAR,
                    order_id=order_id
                )
                log.info(f"Order {order_id} cancelled successfully")
                return True
        except Exception as e:
            log.error(f"Error cancelling order {order_id}: {e}")
            return False
    
    async def get_order_status(self, order_id: str) -> Optional[Dict[str, Any]]:
        """Get the status of an existing order."""
        try:
            async with self.rate_limiter:
                order_history = self.kite.order_history(order_id)
                if order_history:
                    return order_history[-1]  # Return latest status
                return None
        except Exception as e:
            log.error(f"Error fetching order status {order_id}: {e}")
            return None
    
    async def get_holdings(self) -> Optional[List[Dict[str, Any]]]:
        """Get current holdings from Kite."""
        try:
            async with self.rate_limiter:
                holdings = self.kite.holdings()
                return holdings
        except Exception as e:
            log.error(f"Error fetching holdings: {e}")
            return None
    
    async def get_positions(self) -> Optional[Dict[str, Any]]:
        """Get current positions from Kite."""
        try:
            async with self.rate_limiter:
                positions = self.kite.positions()
                return positions
        except Exception as e:
            log.error(f"Error fetching positions: {e}")
            return None
    
    async def close_connections(self):
        """Close any open connections."""
        # Kite Connect doesn't require explicit connection closing
        pass

# Create global execution engine instance
kite_execution_engine = KiteExecutionEngine()
