import asyncio
import logging
from typing import Dict, Any, Optional, List, Tuple
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass
from enum import Enum
import ccxt.async_support as ccxt
from ccxt import NetworkError, ExchangeError, InsufficientFunds, InvalidOrder
import json

from config import settings
from database import db_manager

log = logging.getLogger(__name__)

class OrderStatus(Enum):
    PENDING = "pending"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"
    EXPIRED = "expired"

class OrderType(Enum):
    MARKET = "market"
    LIMIT = "limit"
    STOP_MARKET = "stop_market"
    STOP_LIMIT = "stop_limit"

@dataclass
class OrderRequest:
    """Order request with all necessary details."""
    symbol: str
    side: str  # 'buy' or 'sell'
    order_type: OrderType
    quantity: float
    price: Optional[float] = None
    stop_price: Optional[float] = None
    time_in_force: str = "GTC"
    reduce_only: bool = False
    post_only: bool = False
    client_order_id: Optional[str] = None

@dataclass
class OrderResult:
    """Result of an order execution."""
    success: bool
    order_id: Optional[str] = None
    status: OrderStatus = OrderStatus.REJECTED
    filled_quantity: float = 0.0
    avg_fill_price: float = 0.0
    total_cost: float = 0.0
    fees: float = 0.0
    slippage: float = 0.0
    venue: str = ""
    error_message: Optional[str] = None
    timestamp: datetime = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now(timezone.utc)

class ExecutionEngine:
    """Production-ready execution engine with risk management and multi-venue support."""
    
    def __init__(self):
        self.exchanges: Dict[str, ccxt.Exchange] = {}
        self.rate_limiters: Dict[str, asyncio.Semaphore] = {}
        self.order_cache: Dict[str, Dict[str, Any]] = {}
        self._initialize_exchanges()
    
    def _initialize_exchanges(self):
        """Initialize exchange connections with proper configuration."""
        exchange_configs = {
            'bybit': {
                'apiKey': settings.exchange.bybit_api_key,
                'secret': settings.exchange.bybit_secret,
                'sandbox': settings.exchange.bybit_testnet,
                'options': {'defaultType': 'linear'}
            },
            'deribit': {
                'apiKey': settings.exchange.deribit_api_key,
                'secret': settings.exchange.deribit_secret,
                'sandbox': settings.exchange.deribit_testnet
            },
            'okx': {
                'apiKey': settings.exchange.okx_api_key,
                'secret': settings.exchange.okx_secret,
                'password': settings.exchange.okx_passphrase,
                'sandbox': settings.exchange.okx_testnet
            }
        }
        
        for exchange_name, config in exchange_configs.items():
            if config['apiKey'] and config['secret']:
                try:
                    exchange_class = getattr(ccxt, exchange_name)
                    self.exchanges[exchange_name] = exchange_class(config)
                    # Rate limiting: 10 requests per second per exchange
                    self.rate_limiters[exchange_name] = asyncio.Semaphore(10)
                    log.info(f"Initialized {exchange_name} exchange connection")
                except Exception as e:
                    log.error(f"Failed to initialize {exchange_name}: {e}")
    
    async def get_best_execution_venue(self, symbol: str, quantity: float, side: str) -> Dict[str, Any]:
        """Find the best execution venue based on liquidity and fees."""
        venues = []
        
        for exchange_name, exchange in self.exchanges.items():
            try:
                async with self.rate_limiters[exchange_name]:
                    # Get order book
                    order_book = await exchange.fetch_order_book(symbol, limit=10)
                    
                    if not order_book or not order_book['bids'] or not order_book['asks']:
                        continue
                    
                    # Calculate execution quality
                    if side == 'sell':
                        # For selling, look at bids (what we can sell for)
                        best_price = order_book['bids'][0][0]
                        total_liquidity = sum(bid[1] for bid in order_book['bids'][:5])
                    else:
                        # For buying, look at asks (what we can buy for)
                        best_price = order_book['asks'][0][0]
                        total_liquidity = sum(ask[1] for ask in order_book['asks'][:5])
                    
                    # Estimate slippage
                    estimated_slippage = self._estimate_slippage(order_book, quantity, side)
                    
                    venues.append({
                        'exchange': exchange_name,
                        'best_price': best_price,
                        'liquidity': total_liquidity,
                        'estimated_slippage': estimated_slippage,
                        'score': self._calculate_venue_score(best_price, total_liquidity, estimated_slippage)
                    })
                    
            except Exception as e:
                log.warning(f"Error getting order book from {exchange_name}: {e}")
                continue
        
        if not venues:
            raise ValueError(f"No suitable execution venues found for {symbol}")
        
        # Sort by score (higher is better)
        venues.sort(key=lambda x: x['score'], reverse=True)
        return venues[0]
    
    def _estimate_slippage(self, order_book: Dict[str, Any], quantity: float, side: str) -> float:
        """Estimate slippage for a given order size."""
        if side == 'sell':
            levels = order_book['bids']
        else:
            levels = order_book['asks']
        
        remaining_quantity = quantity
        total_cost = 0.0
        
        for price, size in levels:
            if remaining_quantity <= 0:
                break
            
            fill_size = min(remaining_quantity, size)
            total_cost += fill_size * price
            remaining_quantity -= fill_size
        
        if quantity == 0:
            return 0.0
        
        avg_price = total_cost / quantity
        reference_price = levels[0][0]  # Best bid/ask
        
        return abs(avg_price - reference_price) / reference_price * 100
    
    def _calculate_venue_score(self, price: float, liquidity: float, slippage: float) -> float:
        """Calculate a score for venue selection."""
        # Higher price is better for selling, lower for buying
        # Higher liquidity is better
        # Lower slippage is better
        price_score = price / 1000  # Normalize price
        liquidity_score = min(liquidity / 1000, 1.0)  # Cap liquidity score
        slippage_score = max(0, 1 - slippage / 10)  # Lower slippage = higher score
        
        return price_score + liquidity_score + slippage_score
    
    async def execute_order(self, order_request: OrderRequest, telegram_id: int) -> OrderResult:
        """Execute an order with full risk management and monitoring."""
        
        # 1. Pre-trade risk checks
        risk_check = await self._perform_risk_checks(order_request, telegram_id)
        if not risk_check['passed']:
            return OrderResult(
                success=False,
                error_message=risk_check['reason']
            )
        
        # 2. Find best execution venue
        try:
            venue_info = await self.get_best_execution_venue(
                order_request.symbol,
                order_request.quantity,
                order_request.side
            )
        except ValueError as e:
            return OrderResult(
                success=False,
                error_message=str(e)
            )
        
        # 3. Check slippage limits
        if venue_info['estimated_slippage'] > settings.trading.max_slippage_pct:
            return OrderResult(
                success=False,
                error_message=f"Estimated slippage {venue_info['estimated_slippage']:.2f}% exceeds limit {settings.trading.max_slippage_pct}%"
            )
        
        # 4. Execute the order
        exchange_name = venue_info['exchange']
        exchange = self.exchanges[exchange_name]
        
        try:
            async with self.rate_limiters[exchange_name]:
                # Prepare order parameters
                order_params = {
                    'symbol': order_request.symbol,
                    'type': order_request.order_type.value,
                    'side': order_request.side,
                    'amount': order_request.quantity,
                    'params': {
                        'reduceOnly': order_request.reduce_only,
                        'postOnly': order_request.post_only
                    }
                }
                
                if order_request.price:
                    order_params['price'] = order_request.price
                
                if order_request.stop_price:
                    order_params['params']['stopPrice'] = order_request.stop_price
                
                if order_request.client_order_id:
                    order_params['params']['clientOrderId'] = order_request.client_order_id
                
                # Place the order
                order = await exchange.create_order(**order_params)
                
                # Wait for order to be filled (for market orders)
                if order_request.order_type == OrderType.MARKET:
                    await asyncio.sleep(1)  # Give time for market order to fill
                    order = await exchange.fetch_order(order['id'], order_request.symbol)
                
                # 5. Process the result
                result = self._process_order_result(order, exchange_name, venue_info)
                
                # 6. Log the trade
                if result.success:
                    await self._log_trade(result, telegram_id, order_request)
                
                return result
                
        except InsufficientFunds as e:
            return OrderResult(
                success=False,
                error_message=f"Insufficient funds: {str(e)}"
            )
        except InvalidOrder as e:
            return OrderResult(
                success=False,
                error_message=f"Invalid order: {str(e)}"
            )
        except NetworkError as e:
            return OrderResult(
                success=False,
                error_message=f"Network error: {str(e)}"
            )
        except ExchangeError as e:
            return OrderResult(
                success=False,
                error_message=f"Exchange error: {str(e)}"
            )
        except Exception as e:
            log.error(f"Unexpected error executing order: {e}")
            return OrderResult(
                success=False,
                error_message=f"Unexpected error: {str(e)}"
            )
    
    async def _perform_risk_checks(self, order_request: OrderRequest, telegram_id: int) -> Dict[str, Any]:
        """Perform comprehensive risk checks before order execution."""
        
        # 1. Check order size limits
        estimated_value = order_request.quantity * (order_request.price or 0)
        if estimated_value < settings.trading.min_order_size_usd:
            return {
                'passed': False,
                'reason': f"Order value ${estimated_value:.2f} below minimum ${settings.trading.min_order_size_usd}"
            }
        
        if estimated_value > settings.trading.max_position_size_usd:
            return {
                'passed': False,
                'reason': f"Order value ${estimated_value:.2f} exceeds maximum ${settings.trading.max_position_size_usd}"
            }
        
        # 2. Check daily loss limits
        daily_pnl = await self._get_daily_pnl(telegram_id)
        if daily_pnl < -settings.trading.max_daily_loss_usd:
            return {
                'passed': False,
                'reason': f"Daily loss limit exceeded: ${daily_pnl:.2f}"
            }
        
        # 3. Check rate limits
        if not await self._check_rate_limits(telegram_id):
            return {
                'passed': False,
                'reason': "Rate limit exceeded"
            }
        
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
                if trade.action in ['short', 'sell_call']:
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
    
    def _process_order_result(self, order: Dict[str, Any], exchange_name: str, venue_info: Dict[str, Any]) -> OrderResult:
        """Process the order result and calculate metrics."""
        
        status = OrderStatus(order.get('status', 'rejected'))
        filled_quantity = float(order.get('filled', 0))
        avg_price = float(order.get('average', 0))
        total_cost = filled_quantity * avg_price if avg_price > 0 else 0
        
        # Calculate fees
        fees = 0.0
        if 'fee' in order and order['fee']:
            fees = float(order['fee']['cost']) if isinstance(order['fee'], dict) else float(order['fee'])
        
        # Calculate slippage
        slippage = venue_info['estimated_slippage'] if status == OrderStatus.FILLED else 0.0
        
        return OrderResult(
            success=status in [OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED],
            order_id=order.get('id'),
            status=status,
            filled_quantity=filled_quantity,
            avg_fill_price=avg_price,
            total_cost=total_cost,
            fees=fees,
            slippage=slippage,
            venue=exchange_name
        )
    
    async def _log_trade(self, result: OrderResult, telegram_id: int, order_request: OrderRequest):
        """Log the trade to the database."""
        
        hedge_data = {
            'hedge_type': 'perp' if 'PERP' in order_request.symbol else 'option',
            'action': order_request.side,
            'size': result.filled_quantity,
            'symbol': order_request.symbol,
            'price': result.avg_fill_price,
            'total_cost_usd': result.total_cost,
            'fees_usd': result.fees,
            'slippage_usd': result.slippage,
            'venue': result.venue,
            'order_id': result.order_id,
            'status': result.status.value,
            'details': json.dumps({
                'order_type': order_request.order_type.value,
                'client_order_id': order_request.client_order_id,
                'time_in_force': order_request.time_in_force
            })
        }
        
        # Log to database
        db_manager.log_hedge(telegram_id, hedge_data)
        
        # Update portfolio holdings
        quantity_change = result.filled_quantity
        if order_request.side == 'sell':
            quantity_change = -quantity_change
        
        db_manager.upsert_holding(
            telegram_id,
            order_request.symbol,
            'perp' if 'PERP' in order_request.symbol else 'option',
            quantity_change,
            result.avg_fill_price
        )
        
        # Cache order for rate limiting
        self.order_cache[result.order_id] = {
            'telegram_id': telegram_id,
            'timestamp': result.timestamp
        }
    
    async def cancel_order(self, exchange_name: str, order_id: str, symbol: str) -> bool:
        """Cancel an existing order."""
        if exchange_name not in self.exchanges:
            return False
        
        try:
            async with self.rate_limiters[exchange_name]:
                await self.exchanges[exchange_name].cancel_order(order_id, symbol)
                return True
        except Exception as e:
            log.error(f"Error cancelling order {order_id}: {e}")
            return False
    
    async def get_order_status(self, exchange_name: str, order_id: str, symbol: str) -> Optional[Dict[str, Any]]:
        """Get the status of an existing order."""
        if exchange_name not in self.exchanges:
            return None
        
        try:
            async with self.rate_limiters[exchange_name]:
                return await self.exchanges[exchange_name].fetch_order(order_id, symbol)
        except Exception as e:
            log.error(f"Error fetching order status {order_id}: {e}")
            return None
    
    async def close_connections(self):
        """Close all exchange connections."""
        for exchange_name, exchange in self.exchanges.items():
            try:
                await exchange.close()
                log.info(f"Closed {exchange_name} connection")
            except Exception as e:
                log.error(f"Error closing {exchange_name} connection: {e}")

# Create global execution engine instance
execution_engine = ExecutionEngine()
