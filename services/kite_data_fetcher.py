import asyncio
import logging
import pandas as pd
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
import pytz
from kiteconnect import KiteConnect
from kiteconnect.exceptions import KiteException
import yfinance as yf

from config import settings

log = logging.getLogger(__name__)

class KiteDataFetcher:
    """Indian market data fetcher using Kite Connect API."""
    
    def __init__(self):
        self.kite = None
        self.access_token = None
        self.is_authenticated = False
        self._initialize_kite()
        
        # Indian market timezone
        self.ist_tz = pytz.timezone('Asia/Kolkata')
        
        # Common Indian indices and their symbols
        self.indices = {
            'NIFTY 50': 'NIFTY 50',
            'BANK NIFTY': 'NIFTY BANK',
            'NIFTY FIN SERVICE': 'NIFTY FIN SERVICE',
            'NIFTY IT': 'NIFTY IT',
            'NIFTY PHARMA': 'NIFTY PHARMA',
            'NIFTY AUTO': 'NIFTY AUTO',
            'NIFTY FMCG': 'NIFTY FMCG',
            'NIFTY METAL': 'NIFTY METAL',
            'NIFTY REALTY': 'NIFTY REALTY',
            'NIFTY PSU BANK': 'NIFTY PSU BANK'
        }
        
        # Common stock symbols
        self.stocks = {
            'RELIANCE': 'RELIANCE',
            'TCS': 'TCS',
            'HDFC BANK': 'HDFCBANK',
            'INFOSYS': 'INFY',
            'ICICI BANK': 'ICICIBANK',
            'HINDUNILVR': 'HINDUNILVR',
            'ITC': 'ITC',
            'SBIN': 'SBIN',
            'BHARTIARTL': 'BHARTIARTL',
            'AXIS BANK': 'AXISBANK'
        }
    
    def _initialize_kite(self):
        """Initialize Kite Connect API."""
        try:
            self.kite = KiteConnect(api_key=settings.kite.api_key)
            
            # Set access token if available
            if settings.kite.access_token:
                self.kite.set_access_token(settings.kite.access_token)
                self.access_token = settings.kite.access_token
                self.is_authenticated = True
                log.info("Kite Connect initialized with access token")
            else:
                log.warning("No access token provided. Authentication required.")
                
        except Exception as e:
            log.error(f"Failed to initialize Kite Connect: {e}")
            raise
    
    async def authenticate(self, user_id: str, password: str, pin: str) -> bool:
        """Authenticate with Kite Connect using credentials."""
        try:
            # Generate login URL
            login_url = self.kite.login_url()
            log.info(f"Please visit this URL to login: {login_url}")
            
            # For automated login (requires user credentials)
            if user_id and password and pin:
                try:
                    # This is a simplified approach - in production, you'd need to handle the full OAuth flow
                    log.info("Attempting automated login...")
                    # Note: This is a placeholder - actual implementation requires proper OAuth handling
                    return False
                except Exception as e:
                    log.error(f"Automated login failed: {e}")
                    return False
            
            return False
            
        except Exception as e:
            log.error(f"Authentication failed: {e}")
            return False
    
    def set_access_token(self, access_token: str):
        """Set access token manually."""
        try:
            self.kite.set_access_token(access_token)
            self.access_token = access_token
            self.is_authenticated = True
            log.info("Access token set successfully")
        except Exception as e:
            log.error(f"Failed to set access token: {e}")
    
    async def get_index_price(self, index_name: str = "NIFTY 50") -> Optional[float]:
        """Get current price of an index."""
        try:
            if not self.is_authenticated:
                log.error("Not authenticated with Kite")
                return None
            
            # Get quote for the index
            quote = self.kite.quote(f"NSE:{index_name}")
            if quote and f"NSE:{index_name}" in quote:
                price = quote[f"NSE:{index_name}"]["last_price"]
                log.debug(f"Fetched {index_name} price: {price}")
                return price
            else:
                log.error(f"No quote data for {index_name}")
                return None
                
        except KiteException as e:
            log.error(f"Kite API error getting {index_name} price: {e}")
            return None
        except Exception as e:
            log.error(f"Unexpected error getting {index_name} price: {e}")
            return None
    
    async def get_stock_price(self, symbol: str) -> Optional[float]:
        """Get current price of a stock."""
        try:
            if not self.is_authenticated:
                log.error("Not authenticated with Kite")
                return None
            
            # Get quote for the stock
            quote = self.kite.quote(f"NSE:{symbol}")
            if quote and f"NSE:{symbol}" in quote:
                price = quote[f"NSE:{symbol}"]["last_price"]
                log.debug(f"Fetched {symbol} price: {price}")
                return price
            else:
                log.error(f"No quote data for {symbol}")
                return None
                
        except KiteException as e:
            log.error(f"Kite API error getting {symbol} price: {e}")
            return None
        except Exception as e:
            log.error(f"Unexpected error getting {symbol} price: {e}")
            return None
    
    async def get_futures_price(self, symbol: str, expiry: str) -> Optional[float]:
        """Get current price of a futures contract."""
        try:
            if not self.is_authenticated:
                log.error("Not authenticated with Kite")
                return None
            
            # Format: NIFTY23DEC15000CE
            futures_symbol = f"NFO:{symbol}{expiry}"
            quote = self.kite.quote(futures_symbol)
            if quote and futures_symbol in quote:
                price = quote[futures_symbol]["last_price"]
                log.debug(f"Fetched {futures_symbol} price: {price}")
                return price
            else:
                log.error(f"No quote data for {futures_symbol}")
                return None
                
        except KiteException as e:
            log.error(f"Kite API error getting futures price: {e}")
            return None
        except Exception as e:
            log.error(f"Unexpected error getting futures price: {e}")
            return None
    
    async def get_options_chain(self, underlying: str, expiry: str) -> Optional[Dict[str, Any]]:
        """Get options chain for an underlying."""
        try:
            if not self.is_authenticated:
                log.error("Not authenticated with Kite")
                return None
            
            # Get instruments for the underlying
            instruments = self.kite.instruments("NFO")
            
            # Filter for the specific underlying and expiry
            options = []
            for instrument in instruments:
                if (instrument['name'] == underlying and 
                    instrument['expiry'] == expiry and 
                    instrument['instrument_type'] in ['CE', 'PE']):
                    options.append(instrument)
            
            if not options:
                log.error(f"No options found for {underlying} {expiry}")
                return None
            
            # Get quotes for all options
            symbols = [f"NFO:{opt['tradingsymbol']}" for opt in options]
            quotes = self.kite.quote(symbols)
            
            # Organize by strike and type
            options_chain = {}
            for option in options:
                symbol = f"NFO:{option['tradingsymbol']}"
                if symbol in quotes:
                    quote = quotes[symbol]
                    strike = option['strike']
                    option_type = option['instrument_type']
                    
                    if strike not in options_chain:
                        options_chain[strike] = {}
                    
                    options_chain[strike][option_type] = {
                        'symbol': option['tradingsymbol'],
                        'last_price': quote['last_price'],
                        'bid': quote['depth']['buy'][0]['price'] if quote['depth']['buy'] else 0,
                        'ask': quote['depth']['sell'][0]['price'] if quote['depth']['sell'] else 0,
                        'volume': quote['volume'],
                        'oi': quote['oi']
                    }
            
            log.info(f"Fetched options chain for {underlying} {expiry}: {len(options_chain)} strikes")
            return options_chain
            
        except KiteException as e:
            log.error(f"Kite API error getting options chain: {e}")
            return None
        except Exception as e:
            log.error(f"Unexpected error getting options chain: {e}")
            return None
    
    async def fetch_historical_data(self, symbol: str, from_date: datetime, to_date: datetime, 
                                  interval: str = "day") -> Optional[pd.DataFrame]:
        """Fetch historical data for a symbol."""
        try:
            if not self.is_authenticated:
                log.error("Not authenticated with Kite")
                return None
            
            # Convert dates to IST
            from_date_ist = from_date.astimezone(self.ist_tz)
            to_date_ist = to_date.astimezone(self.ist_tz)
            
            # Get historical data
            data = self.kite.historical_data(
                instrument_token=self._get_instrument_token(symbol),
                from_date=from_date_ist.date(),
                to_date=to_date_ist.date(),
                interval=interval
            )
            
            if not data:
                log.warning(f"No historical data for {symbol}")
                return None
            
            # Convert to DataFrame
            df = pd.DataFrame(data)
            df['timestamp'] = pd.to_datetime(df['date'])
            df = df.drop('date', axis=1)
            
            log.info(f"Fetched {len(df)} historical data points for {symbol}")
            return df
            
        except KiteException as e:
            log.error(f"Kite API error fetching historical data: {e}")
            return None
        except Exception as e:
            log.error(f"Unexpected error fetching historical data: {e}")
            return None
    
    def _get_instrument_token(self, symbol: str) -> Optional[int]:
        """Get instrument token for a symbol."""
        try:
            # This is a simplified approach - you'd need to cache instrument tokens
            # or fetch them from the instruments API
            instruments = self.kite.instruments("NSE")
            for instrument in instruments:
                if instrument['tradingsymbol'] == symbol:
                    return instrument['instrument_token']
            return None
        except Exception as e:
            log.error(f"Error getting instrument token for {symbol}: {e}")
            return None
    
    async def get_portfolio(self) -> Optional[Dict[str, Any]]:
        """Get current portfolio holdings."""
        try:
            if not self.is_authenticated:
                log.error("Not authenticated with Kite")
                return None
            
            portfolio = self.kite.portfolio()
            log.info(f"Fetched portfolio with {len(portfolio)} holdings")
            return portfolio
            
        except KiteException as e:
            log.error(f"Kite API error getting portfolio: {e}")
            return None
        except Exception as e:
            log.error(f"Unexpected error getting portfolio: {e}")
            return None
    
    async def get_positions(self) -> Optional[Dict[str, Any]]:
        """Get current positions."""
        try:
            if not self.is_authenticated:
                log.error("Not authenticated with Kite")
                return None
            
            positions = self.kite.positions()
            log.info(f"Fetched positions: {len(positions.get('net', []))} net positions")
            return positions
            
        except KiteException as e:
            log.error(f"Kite API error getting positions: {e}")
            return None
        except Exception as e:
            log.error(f"Unexpected error getting positions: {e}")
            return None
    
    def is_market_open(self) -> bool:
        """Check if Indian market is currently open."""
        now = datetime.now(self.ist_tz)
        
        # Check if it's a weekday
        if now.weekday() >= 5:  # Saturday = 5, Sunday = 6
            return False
        
        # Check trading hours
        start_time = datetime.strptime(settings.indian_market.trading_hours_start, "%H:%M").time()
        end_time = datetime.strptime(settings.indian_market.trading_hours_end, "%H:%M").time()
        
        return start_time <= now.time() <= end_time
    
    async def close_connections(self):
        """Close any open connections."""
        # Kite Connect doesn't require explicit connection closing
        pass

# Create global instance
kite_data_fetcher = KiteDataFetcher()
